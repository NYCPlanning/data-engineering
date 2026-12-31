"""A build, one stage at a time, for a launch request: plan, load, transform, package, QA,
then (separately) promote to a draft and publish it.

Each stage is its own call, so an orchestrator can run them as separate steps, in separate
processes, and re-run from the one that failed. A stage's output is a location
(dcpy.lifecycle.stores.locations: a builds store connector and the key
`{product}/{build id}/{stage}/`): a stage takes the locations it reads, pulls them, ends by
pushing its own output there, and returns a receipt naming the location it wrote. The builds
connector caches what it pushes, so on one machine the next stage's pull reads nothing from the
store.

    planned = run.plan(BuildRequest(product="template"))         # plan/: the lock file
    loaded = run.load(planned.location)                          # the build's schema / DuckDB file
    built = run.transform(planned.location, loaded)              # build/
    packaged = run.package(built.location)                       # package/, a folder per dataset
    qaed = run.qa(built.location, packaged.location)             # qa/
    draft = run.promote(built.location.product, built.location.build_id)
    run.request_review(draft, built.location.build_id)
    run.publish(draft.product, draft.version)

A build can start from an earlier build's output instead of planning, loading and transforming
(`BuildRequest.from_build`): `from_build` writes the new build's plan/ and build/ from that
build's, and package and QA follow as above:

    built = run.from_build(BuildRequest(product="template", from_build="20261223T0930-24Q3"))

Load's output is the build's tables, in the build engine (its schema, or its DuckDB file), not a
folder in a store: its receipt says where they are, and transform records it in the build's
build_metadata.json (`load_result`). A stage with nothing to do (a recipe without a package
section or QA commands) returns an empty location, its receipt saying why.

The product's commands run inside their stage, in the product's directory and with the build's
environment (`_in_build`), BUILD_ENGINE_DB among it: the product's build database
(dcpy.lifecycle.builds.engine.build_databases, registered by the house package).
"""

import os
import shutil
import sys
import tempfile
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

from pydantic import BaseModel

from dcpy.configuration import PRODUCTS_DIR
from dcpy.lifecycle import config as lifecycle_config
from dcpy.lifecycle.builds import config as build_config
from dcpy.lifecycle.builds import dbt_results, engine, metadata, recipe_config
from dcpy.lifecycle.builds import plan as build_plan
from dcpy.lifecycle.builds.models import BuildMetadata, LoadResult, Recipe
from dcpy.lifecycle.builds.version_index import VersionIndex
from dcpy.lifecycle.launch import BuildRequest
from dcpy.lifecycle.stores import locations
from dcpy.lifecycle.stores.locations import Location
from dcpy.lifecycle.stores.models import DraftKey, PublishKey
from dcpy.utils.logging import logger

LOCK_FILE = "recipe.lock.yml"
BUILD_METADATA_FILE = "build_metadata.json"


### Receipts: what each stage returns, naming the location it wrote
class Planned(BaseModel, extra="forbid"):
    location: Location  # plan/: the lock file
    version: str
    schema_name: str  # the build's schema in the build engine
    # The product's build database (engine.build_databases); None for a product that isn't
    # on Postgres, or when none is registered (the environment's BUILD_ENGINE_DB is used).
    database: str | None = None
    # The build's config values that differ from their defaults (recipe_config.custom).
    config: dict = {}

    @property
    def build_id(self) -> str:
        return self.location.build_id


class Loaded(BaseModel, extra="forbid"):
    plan: Location  # the plan it loaded
    engine: str  # engine.engine_name: postgres or duckdb
    schema_name: str
    database: str | None = (
        None  # Postgres' BUILD_ENGINE_DB, when it loaded into Postgres
    )
    duckdb_path: str | None = (
        None  # the build's DuckDB file, when it loaded into DuckDB
    )
    result: LoadResult


class Built(BaseModel, extra="forbid"):
    location: Location  # build/: the transform's output, with the lock file
    plan: Location
    metadata: BuildMetadata  # its build_metadata.json

    @property
    def from_build(self) -> str | None:
        return self.metadata.from_build


class Packaged(BaseModel, extra="forbid"):
    location: Location  # package/; empty for a recipe without a package section
    build: Location  # the build output it packaged
    datasets: dict[str, Location] = {}  # each dataset's package/{dataset}/
    note: str = ""  # why it's empty


class QAed(BaseModel, extra="forbid"):
    location: Location  # qa/; empty for a recipe without QA commands, or QA that wrote nothing
    build: Location
    package: Location
    note: str = ""


### Plan
def plan(
    request: BuildRequest,
    *,
    products_dir: Path = PRODUCTS_DIR,
    version_index: VersionIndex | None = None,
) -> Planned:
    """Resolve the request's recipe into a lock file, pushed to the build's plan/. Fails before
    planning for a product without the build database it needs, and after for a recipe that
    sets BUILD_ENGINE_DB itself (engine.build_databases)."""
    if request.from_build:
        raise ValueError(
            "A request with from_build isn't planned: it's built from that build (from_build)"
        )
    recipe_path = build_plan.request_recipe_path(request, products_dir)
    databases = engine.build_databases()
    database = databases.database(request.product) if databases else None
    recipe = build_plan.plan_recipe(
        recipe_path,
        request.version,
        version_index=version_index,
        config_overrides=request.config,
    )
    assert recipe.version and recipe.build_name, "planning sets version and build id"
    if databases:
        databases.check_recipe(recipe, database)
    build_dir = _empty_build_dir(recipe)
    lock_path = build_plan.generate_lock_file(
        recipe_path, recipe, output_path=build_dir / LOCK_FILE
    )
    planned = Planned(
        location=_push_plan(recipe, lock_path),
        version=recipe.version,
        schema_name=metadata.build_schema_name(recipe.product, recipe.build_name),
        database=database,
        config=recipe_config.custom(recipe),
    )
    logger.info(
        f"Planned {recipe.product} build {planned.build_id}: {planned.location}"
    )
    return planned


def _connector(recipe: Recipe) -> str:
    """The builds store connector a build's stages push to: its build stage's `destination`,
    or the default builds connector (DCPY_BUILDS_CONNECTOR)."""
    stage = recipe.stage_config.get(build_config.BUILD_STAGE_KEY)
    if stage and stage.destination:
        return stage.destination
    return lifecycle_config.connector_name("builds", "default_builds_connector")


def _location(recipe: Recipe, stage) -> Location:
    assert recipe.build_name, "a planned recipe has a build id"
    return locations.location(
        _connector(recipe), recipe.product, recipe.build_name, stage
    )


def _empty_build_dir(recipe: Recipe) -> Path:
    """The build's local folder, empty. It's per product and version, so an earlier build's
    files would otherwise be pushed with this one."""
    assert recipe.version
    build_dir = build_config.get_recipe_build_dir(
        recipe.product, recipe.version, recipe
    )
    for folder in {
        build_config.get_build_root(recipe.product, recipe.version),
        build_dir,
    }:
        if folder.exists():
            logger.info(f"Clearing {folder}, left by an earlier build")
            shutil.rmtree(folder)
    build_dir.parent.mkdir(parents=True, exist_ok=True)
    return build_dir


def _scratch() -> tempfile.TemporaryDirectory:
    """A temporary folder in the lifecycle data dir, beside the build's (and the store cache,
    so its files link there rather than copy)."""
    data_dir = Path(lifecycle_config.CONF["local_data_path"])
    data_dir.mkdir(parents=True, exist_ok=True)
    return tempfile.TemporaryDirectory(dir=data_dir)


def _push_plan(recipe: Recipe, lock_path: Path) -> Location:
    """Push the lock file, alone, as the build's plan/."""
    from dcpy.lifecycle.stores.connectors import link_tree

    with _scratch() as tmp:
        folder = Path(tmp) / "plan"
        folder.mkdir()
        link_tree(lock_path.parent, folder, only={LOCK_FILE})
        return locations.push(_location(recipe, "plan"), folder)


def _push_output(out: Location, folder: Path) -> Location:
    """Push a stage's output folder; an empty location for one with no files in it (a store
    keeps no empty folders)."""
    if not any(p.is_file() for p in folder.rglob("*")):
        logger.info(f"Nothing to push to {out}")
        return locations.empty(out)
    return locations.push(out, folder)


def _working_lock(recipe: Recipe, plan_dir: Path) -> Path:
    """The lock file in the build's local folder, where the product's commands and load and
    export expect it: the pulled plan's. Already there on the machine that planned it."""
    assert recipe.version
    build_dir = build_config.get_recipe_build_dir(
        recipe.product, recipe.version, recipe
    )
    lock, pulled = build_dir / LOCK_FILE, plan_dir / LOCK_FILE
    if not (lock.is_file() and lock.read_bytes() == pulled.read_bytes()):
        build_dir.mkdir(parents=True, exist_ok=True)
        tmp = lock.with_name(f".{LOCK_FILE}.tmp")
        shutil.copyfile(pulled, tmp)
        tmp.replace(lock)  # a new file: the old one may be linked into the store cache
    return lock


def _pulled_recipe(location: Location) -> tuple[Path, Recipe]:
    """`location`'s folder, pulled, and its lock file's recipe."""
    folder = locations.pull(location)
    lock = folder / LOCK_FILE
    if not lock.is_file():
        raise FileNotFoundError(f"No {LOCK_FILE} in {location}")
    return folder, build_plan.recipe_from_yaml(lock)


### The product's commands, in their stage
def _stage_env(recipe: Recipe, product_folder: str) -> dict[str, str | None]:
    """The environment a build's stages run the product's commands in: the recipe's and its
    build stage's env, its resolved config as DBT_VARS (recipe_config.env), the build's
    schema, its local output folder (where the lock file is), its dbt target, outside the
    output (dbt_results.target_dir), and the product's build database (BUILD_ENGINE_DB;
    None: unset), when engine.build_databases decides it."""
    assert recipe.version and recipe.build_name
    env: dict[str, str | None] = dict(recipe.env or {})
    stage = recipe.stage_config.get(build_config.BUILD_STAGE_KEY)
    if stage and stage.env:
        env.update(stage.env)
    env.update(recipe_config.env(recipe))
    env.update(
        BUILD_ENGINE_SCHEMA=metadata.build_schema_name(
            recipe.product, recipe.build_name
        ),
        BUILD_ENV_OUTPUT_DIR=str(
            build_config.get_recipe_build_dir(recipe.product, recipe.version, recipe)
        ),
        DBT_TARGET_PATH=str(dbt_results.target_dir(recipe.product, recipe.build_name)),
    )
    databases = engine.build_databases()
    if databases:
        env["BUILD_ENGINE_DB"] = databases.database(product_folder)
    # Load needs it too, not only the commands: a recipe's preprocessors can read it at
    # import (facdb's do).
    server = os.environ.get("BUILD_ENGINE_SERVER")
    database = env.get("BUILD_ENGINE_DB") or os.environ.get("BUILD_ENGINE_DB")
    if server and database:
        from dcpy.lifecycle.builds import build as build_build

        env["BUILD_ENGINE"] = build_build.build_engine_url(
            server, database, str(env["BUILD_ENGINE_SCHEMA"])
        )
    return env


@contextmanager
def _in_build(recipe: Recipe, product_path: Path) -> Iterator[None]:
    """In the product's directory, with the build's environment (_stage_env) and the
    product's modules importable (a recipe's preprocessors, e.g. facdb.pipelines.dispatch).
    All three are put back after."""
    env = _stage_env(recipe, product_path.name)
    saved, cwd, saved_path = dict(os.environ), Path.cwd(), list(sys.path)
    for name, value in env.items():
        if value is None:
            os.environ.pop(name, None)
        else:
            os.environ[name] = value
    os.chdir(product_path)
    sys.path.insert(0, str(product_path.absolute()))
    try:
        yield
    finally:
        os.chdir(cwd)
        os.environ.clear()
        os.environ.update(saved)
        sys.path[:] = saved_path


### Load, transform
def load(plan: Location, *, products_dir: Path = PRODUCTS_DIR) -> Loaded:
    """Load the plan's inputs into the build engine, on the build's schema (and DuckDB file).
    Returns where they are."""
    from dcpy.lifecycle.builds import load as build_load

    plan_dir, recipe = _pulled_recipe(plan)
    lock = _working_lock(recipe, plan_dir)
    schema = metadata.build_schema_name(recipe.product, plan.build_id)
    with _in_build(recipe, products_dir / recipe.product):
        result = build_load.load_source_data_from_resolved_recipe(
            lock, target_schema=schema
        )
        name = engine.engine_name(recipe)
        loaded = Loaded(
            plan=plan,
            engine=name,
            schema_name=schema,
            database=(
                os.environ.get("BUILD_ENGINE_DB") if name == engine.POSTGRES else None
            ),
            duckdb_path=(
                str(engine.duckdb_path(recipe)) if engine.has_duckdb(recipe) else None
            ),
            result=result,
        )
    logger.info(f"Loaded {len(result.datasets)} datasets into {name} {schema}")
    return loaded


def transform(
    plan: Location, loaded: Loaded, *, products_dir: Path = PRODUCTS_DIR
) -> Built:
    """The recipe's build commands (dbt runs here) on what `loaded` loaded, the export, and
    the build metadata (with load's receipt), pushed to the build's build/."""
    from dcpy.lifecycle.builds import build as build_build

    if loaded.plan != plan:
        raise ValueError(f"{loaded.plan} was loaded, not {plan}")
    plan_dir, recipe = _pulled_recipe(plan)
    lock = _working_lock(recipe, plan_dir)
    with _in_build(recipe, products_dir / recipe.product):
        output = build_build.build(
            products_dir / recipe.product, lock, load_result=loaded.result
        ).absolute()
    location = locations.push(_location(recipe, "build"), output)
    return Built(
        location=location,
        plan=plan,
        metadata=BuildMetadata.model_validate_json(
            (output / BUILD_METADATA_FILE).read_text()
        ),
    )


### From an earlier build
def from_build(request: BuildRequest, *, products_dir: Path = PRODUCTS_DIR) -> Built:
    """A new build of the build `request.from_build` names, instead of planning, loading and
    transforming. Its plan/ is the earlier build's lock file with the current recipe's
    package section and stage config, and a new build id (plan.plan_from_build); its build/
    is the earlier build's (linked from the pulled copy, not downloaded again), with that lock
    file and a build_metadata.json naming the earlier build. Package and QA then run on it
    as on any build."""
    from dcpy.lifecycle.builds.artifacts import builds
    from dcpy.lifecycle.stores.connectors import link_tree

    if not request.from_build:
        raise ValueError("The request names no build to build from (from_build)")
    source = builds.build_location(request.product, request.from_build)
    source_dir, source_recipe = _pulled_recipe(source)
    if not source_recipe.version:
        raise ValueError(f"{source} has no version in its {LOCK_FILE}")
    if source_recipe.product != request.product:
        raise ValueError(
            f"{source} is a build of {source_recipe.product}, not {request.product}"
        )
    recipe_path = products_dir / request.product / f"{request.recipe_file}.yml"
    recipe = build_plan.plan_from_build(source_recipe, recipe_path)
    assert recipe.version and recipe.build_name
    if recipe.build_name == source.build_id:
        # build ids are to the minute: the new build would overwrite the one it's from
        raise ValueError(
            f"Build {source.build_id} started this minute, and a build from it would get "
            "the same id: start it again in a minute"
        )

    source_md_path = source_dir / BUILD_METADATA_FILE
    source_md = (
        BuildMetadata.model_validate_json(source_md_path.read_text())
        if source_md_path.is_file()
        else None
    )
    build_dir = _empty_build_dir(recipe)
    link_tree(source_dir, build_dir, skip={LOCK_FILE, BUILD_METADATA_FILE})
    lock_path = build_plan.generate_lock_file(
        recipe_path, recipe, output_path=build_dir / LOCK_FILE
    )
    metadata.write_build_metadata(
        recipe,
        build_dir,
        load_result=source_md.load_result if source_md else None,
        dbt_nodes=source_md.dbt_nodes if source_md else None,
        from_build=source.build_id,
    )
    built = Built(
        plan=_push_plan(recipe, lock_path),
        location=locations.push(_location(recipe, "build"), build_dir),
        metadata=BuildMetadata.model_validate_json(
            (build_dir / BUILD_METADATA_FILE).read_text()
        ),
    )
    logger.info(f"{recipe.product} build {recipe.build_name}, from build {source}")
    return built


### Package, QA
def package(build: Location, *, products_dir: Path = PRODUCTS_DIR) -> Packaged:
    """The package stage (builds.packaging) on `build`, a build's output: the recipe's
    `package` section, from its lock file there. Pushed to the build's package/, a folder per
    dataset; empty for a recipe without a package section, whose export is its package."""
    from dcpy.lifecycle.builds import packaging

    build_dir, recipe = _pulled_recipe(build)
    out = _location(recipe, "package")
    if not recipe.package:
        note = f"{recipe.product} has no package section"
        logger.info(note)
        return Packaged(location=locations.empty(out), build=build, note=note)
    with _in_build(recipe, products_dir / recipe.product):
        package_dir = packaging.package(
            build_dir / LOCK_FILE, products_dir / recipe.product, build_dir
        ).absolute()
    out = _push_output(out, package_dir)
    datasets = {
        p.name: out.at(p.name)
        for p in sorted(package_dir.iterdir())
        if p.is_dir() and not out.empty
    }
    return Packaged(location=out, build=build, datasets=datasets)


def qa(
    build: Location, package: Location, *, products_dir: Path = PRODUCTS_DIR
) -> QAed:
    """The recipe's QA commands on `build`, a build's output, and `package`, its packages
    (BUILD_DIR, PACKAGE_DIR; they write to QA_DIR). Pushed to the build's qa/; empty for a
    recipe without QA commands."""
    from dcpy.lifecycle.builds import qa as build_qa

    build_dir, recipe = _pulled_recipe(build)
    out = _location(recipe, "qa")
    if build_config.QA_STAGE_KEY not in recipe.stage_config:
        note = f"{recipe.product} has no QA stage"
        logger.info(note)
        return QAed(
            location=locations.empty(out), build=build, package=package, note=note
        )
    package_dir = locations.pull(package)
    with _in_build(recipe, products_dir / recipe.product):
        qa_dir = build_qa.run_qa(
            build_dir / LOCK_FILE,
            products_dir / recipe.product,
            build_dir,
            package_dir=package_dir,
        ).absolute()
    out = _push_output(out, qa_dir)
    return QAed(
        location=out,
        build=build,
        package=package,
        note="QA wrote nothing" if out.empty else "",
    )


### Promote, publish
def promote(product: str, build_id: str, summary: str = "") -> DraftKey:
    """Copy an uploaded build to a new draft revision of its version."""
    from dcpy.lifecycle.builds.artifacts import builds

    return builds.promote_to_draft(
        product=product, build=build_id, draft_revision_summary=summary
    )


def request_review(
    draft: DraftKey, build_id: str | None = None, link: str | None = None
) -> str | None:
    """Ask the approvals source (dcpy.lifecycle.approvals) for a review of a promoted draft.
    Returns where the request is, or None when none was made. `link`: the run that promoted
    it. Asking twice for the same draft makes one request."""
    from dcpy.configuration import PUBLISHING_BUCKET
    from dcpy.lifecycle import approvals

    location = f"{draft.path}/"
    if PUBLISHING_BUCKET:
        location = f"{PUBLISHING_BUCKET}/{location}"
    return approvals.request_review(
        approvals.ReviewRequest(
            product=draft.product,
            version=draft.version,
            revision=draft.revision,
            location=location,
            build_id=build_id,
            link=link,
        )
    )


def publish(
    product: str,
    version: str,
    draft_revision_num: int | None = None,
    is_patch: bool = False,
    metadata_file_dir: Path | None = None,
) -> PublishKey:
    """Publish a draft of `version`: revision `draft_revision_num`, or the latest. A
    PublishRequest's fields. Through the published connector (DCPY_PUBLISHED_CONNECTOR), like
    promote through the drafts one.

    Published versions are immutable: an already-published version raises unless `is_patch`,
    which publishes the next patch version (its build_metadata.json gets that version). The
    draft's approval, if it has one, is recorded in the published build_metadata.json; the
    draft's build id and revision name carry over from promote. `metadata_file_dir`: where to
    download the published build_metadata.json (the old publishing CLI's
    --download-metadata)."""
    from dcpy.lifecycle import destination_versions, events, products
    from dcpy.lifecycle.builds.artifacts import drafts, published

    if draft_revision_num is None:
        revisions = drafts.get_dataset_version_revisions(product, version)
        if not revisions:
            raise FileNotFoundError(f"{product} has no drafts of {version}")
        draft = drafts.resolve_full_version(
            product, version, full_revision=revisions[0]
        )
    else:
        draft = drafts.resolve_full_version(
            product, version, revision_num=draft_revision_num
        )
    key = published.publish(
        product,
        version,
        draft_revision_num=draft.revision_num,
        is_patch=is_patch,
        metadata_file_dir=metadata_file_dir,
        approval=find_approval(product, version, draft.revision),
    )
    events.emit(
        events.VersionPublished(
            store=destination_versions.published_store(),
            product=product,
            version=key.version,
        )
    )
    return PublishKey(products.publishing_name(product), key.version)


def publish_build(build: Location, *, is_patch: bool = False) -> PublishKey:
    """Publish a build with no draft, once it's packaged and QA'd: a recipe whose builds aren't
    reviewed (`publish: {review: false}`). The whole build, every stage folder, as a draft
    would be. The approval recorded is the handover: the inputs it was built from
    (handover_approval).

    Published versions are immutable: an already-published version raises unless `is_patch`,
    which publishes the next patch version."""
    from dcpy.lifecycle import destination_versions, events, products
    from dcpy.lifecycle.builds.artifacts import published

    _, recipe = _pulled_recipe(build)
    if recipe.publish.review:
        raise ValueError(
            f"{recipe.product}'s builds are reviewed: promote {build.build_id} to a draft "
            "and publish that (its recipe would say `publish: {review: false}`)"
        )
    key = published.publish_build(
        build.product,
        build.build_id,
        approval=handover_approval(recipe),
        is_patch=is_patch,
        builds_connector=build.connector,
    )
    events.emit(
        events.VersionPublished(
            store=destination_versions.published_store(),
            product=build.product,
            version=key.version,
        )
    )
    return PublishKey(products.publishing_name(build.product), key.version)


def _uploaders(source: str, key: str, version: str) -> set[str]:
    """Who uploaded an input's files, where its connector's storage records it (an `uploader`
    on each file, as an uploading tool sets it); none where it doesn't."""
    from dcpy.lifecycle.connector_registry import connectors

    storage = getattr(connectors[source], "storage", None)
    if not (hasattr(storage, "list_files") and hasattr(storage, "get_metadata")):
        return set()
    try:
        return {
            uploader
            for path, _ in storage.list_files(f"{key}/{version}/")  # type: ignore[union-attr]
            if (uploader := storage.get_metadata(path).get("uploader"))  # type: ignore[union-attr]
        }
    except Exception as e:
        logger.warning(f"Couldn't read who uploaded {source} {key} {version}: {e}")
        return set()


def handover_approval(recipe: Recipe):
    """The approval of a build published with no review: the handover itself. Its approver is
    whoever uploaded the inputs, where their store records it, else the inputs' sources (e.g.
    `bytes.products`, the BYTES release); its link names each input's source and version (or
    its url)."""
    from datetime import datetime, timezone

    from dcpy.lifecycle.approvals import Approval

    assert recipe.version, "a planned recipe has a version"
    approvers: set[str] = set()
    links = []
    for ds in recipe.inputs.datasets:
        assert ds.source and ds.version, "a planned recipe's inputs are resolved"
        approvers |= _uploaders(ds.source, ds.id, ds.version) or {ds.source}
        links.append(ds.url or f"{ds.source}:{ds.id}/{ds.version}")
    return Approval(
        product=recipe.product,
        version=recipe.version,
        approver=", ".join(sorted(approvers)) or "no review",
        time=datetime.now(timezone.utc),
        link=" ".join(links) or None,
    )


def find_approval(product: str, version: str, revision: str):
    """The draft's approval, to record when publishing it. Publishing doesn't require one:
    without it (or without an approvals connector) the version is published unapproved."""
    from dcpy.lifecycle import approvals

    try:
        found = approvals.approval_for(product, version, revision)
    except Exception as e:
        logger.warning(f"Couldn't look up approvals for {product} {version}: {e}")
        return None
    if found:
        logger.info(f"Approved by {found.approver} at {found.time}: {found.link}")
    else:
        logger.warning(f"No approval of {product} {version}/{revision} found")
    return found

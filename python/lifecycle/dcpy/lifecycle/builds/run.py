"""A build, one stage at a time, for a launch request: plan, load, transform, package, QA,
upload, then (separately) promote to a draft and publish it.

Each stage is its own call, so an orchestrator can run them as separate steps, in separate
processes, and re-run from the one that failed. `plan` returns a `PlannedBuild`; every later
stage takes it and finds everything else from it: the lock file sits in the build's output
directory, and the build engine schema and dbt's target follow from the build id.

    build = run.plan(BuildRequest(product="template"))
    run.load(build)
    output = run.transform(build)
    run.package(build)
    run.qa(build)
    run.upload(build, output)
    draft = run.promote(build.product, build.build_id)
    run.request_review(draft, build.build_id)
    run.publish(build.product, build.version)
"""

import os
import shutil
import tempfile
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

from pydantic import BaseModel

from dcpy.configuration import PRODUCTS_DIR
from dcpy.lifecycle.builds import config as build_config
from dcpy.lifecycle.builds import dbt_results, metadata, recipe_config
from dcpy.lifecycle.builds import plan as build_plan
from dcpy.lifecycle.builds.models import LoadResult, Recipe
from dcpy.lifecycle.builds.version_index import VersionIndex
from dcpy.lifecycle.launch import BuildRequest
from dcpy.lifecycle.stores.models import BuildStage, DraftKey, PublishKey
from dcpy.utils.logging import logger

LOCK_FILE = "recipe.lock.yml"


class PlannedBuild(BaseModel, extra="forbid"):
    product: str
    build_id: str  # `{timestamp}-{version}`, assigned by planning
    version: str
    lock_path: str
    product_path: str

    @property
    def schema_name(self) -> str:
        """The build's own schema in the build engine."""
        return metadata.build_schema_name(self.product, self.build_id)

    def recipe(self) -> Recipe:
        return build_plan.recipe_from_yaml(Path(self.lock_path))


def plan(
    request: BuildRequest,
    *,
    products_dir: Path = PRODUCTS_DIR,
    version_index: VersionIndex | None = None,
) -> PlannedBuild:
    """Resolve the request's recipe into a lock file in the build's output directory."""
    from dcpy.lifecycle import products

    recipe_path = build_plan.request_recipe_path(request, products_dir)
    if recipe_path.is_file() and products.is_collected(recipe_path):
        raise ValueError(
            f"{request.product} isn't built here: its build collects "
            "(dcpy.lifecycle.builds.collect, the `collect` job)"
        )
    recipe = build_plan.plan_recipe(
        recipe_path,
        request.version,
        version_index=version_index,
        config_overrides=request.config,
    )
    assert recipe.version and recipe.build_name, "planning sets version and build id"
    # A new build starts from an empty build directory: it's per product and version, so an
    # earlier build's files would otherwise be uploaded with this one.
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
    lock_path = build_plan.generate_lock_file(
        recipe_path, recipe, output_path=build_dir / LOCK_FILE
    )
    planned = PlannedBuild(
        product=recipe.product,
        build_id=recipe.build_name,
        version=recipe.version,
        lock_path=str(lock_path),
        product_path=str(recipe_path.parent),
    )
    logger.info(f"Planned {planned.product} build {planned.build_id}")
    return planned


def stage_env(build: PlannedBuild) -> dict[str, str]:
    """The environment every stage runs in: the recipe's and its build stage's env, its
    resolved config as DBT_VARS (recipe_config.env), the build's schema, its output
    directory (where the lock file is), and its dbt target, outside the output
    (dbt_results.target_dir)."""
    recipe = build.recipe()
    env: dict[str, str] = dict(recipe.env or {})
    stage = recipe.stage_config.get(build_config.BUILD_STAGE_KEY)
    if stage and stage.env:
        env.update(stage.env)
    env.update(recipe_config.env(recipe))
    build_dir = Path(build.lock_path).parent
    env.update(
        BUILD_ENGINE_SCHEMA=build.schema_name,
        BUILD_ENV_OUTPUT_DIR=str(build_dir),
        DBT_TARGET_PATH=str(dbt_results.target_dir(build.product, build.build_id)),
    )
    return env


@contextmanager
def _in_build(build: PlannedBuild) -> Iterator[None]:
    """In the product's directory, with the build's environment."""
    os.environ.update(stage_env(build))
    cwd = Path.cwd()
    os.chdir(build.product_path)
    try:
        yield
    finally:
        os.chdir(cwd)


def load(build: PlannedBuild) -> LoadResult:
    from dcpy.lifecycle.builds import load as build_load

    with _in_build(build):
        return build_load.load_source_data_from_resolved_recipe(
            Path(build.lock_path), target_schema=build.schema_name
        )


def transform(build: PlannedBuild) -> Path:
    """The recipe's build commands (dbt runs here), the export, and the build metadata.
    Returns the build's output directory."""
    from dcpy.lifecycle.builds import build as build_build

    with _in_build(build):
        return build_build.build(Path(build.product_path), Path(build.lock_path))


def package(build: PlannedBuild) -> Path | None:
    """The package stage (builds.packaging.package_stage): the recipe's `package` section,
    or the parquet-first packaging of recipes with stage directories; None for the rest,
    whose export is their package."""
    from dcpy.lifecycle.builds import packaging

    recipe = build.recipe()
    if not (
        recipe.package or (recipe.exports and build_config.uses_stage_dirs(recipe))
    ):
        logger.info(f"{build.product} has no package stage")
        return None
    with _in_build(build):
        return packaging.package_stage(Path(build.lock_path), Path(build.product_path))


def qa(build: PlannedBuild) -> Path | None:
    """The recipe's QA commands; None when it has none."""
    from dcpy.lifecycle.builds import qa as build_qa

    if build_config.QA_STAGE_KEY not in build.recipe().stage_config:
        logger.info(f"{build.product} has no QA stage")
        return None
    with _in_build(build):
        return build_qa.run_qa(Path(build.lock_path), Path(build.product_path))


def upload(
    build: PlannedBuild,
    output_path: Path,
    package_path: Path | None = None,
    qa_path: Path | None = None,
) -> dict[BuildStage, str]:
    """Upload the build's stages to the builds store. Returns each local path uploaded,
    by stage. The plan is the lock file, which also stays in the build's output."""
    from dcpy.lifecycle.builds import build as build_build
    from dcpy.lifecycle.builds.connector import get_builds_default_connector

    with _in_build(build), tempfile.TemporaryDirectory() as tmp:
        build_build.upload_build(Path(output_path), Path(build.lock_path))
        uploaded: dict[BuildStage, str] = {"build": str(output_path)}
        plan_path = Path(tmp) / "plan"
        plan_path.mkdir()
        shutil.copy(build.lock_path, plan_path / LOCK_FILE)
        conn = get_builds_default_connector()
        stages: tuple[tuple[BuildStage, Path | None], ...] = (
            ("plan", plan_path),
            ("package", package_path),
            ("qa", qa_path),
        )
        for stage, path in stages:
            if path is None:
                continue
            conn.push_versioned(
                key=build.product,
                version=build.build_id,
                build_path=Path(path),
                connector_args={},
                stage=stage,
            )
            uploaded[stage] = build.lock_path if stage == "plan" else str(path)
    return uploaded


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

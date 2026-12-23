"""A build from an earlier build's folder (run.from_build, run.from_build_folder): package and QA
run on it exactly as on the folder a transform just wrote, as a new build of the same version
that names the build it's from. Its lock file keeps the earlier build's inputs, config and
exports, and takes the current recipe's package section and stage config."""

import json
from pathlib import Path

import pandas as pd
import pytest

from dcpy.lifecycle.builds import metadata, run
from dcpy.lifecycle.builds import plan as build_plan
from dcpy.lifecycle.builds.models import BuildMetadata, DbtNodeResult
from dcpy.lifecycle.launch import BuildRequest

PRODUCT = "test_product"
LATER = "20991231T2359"  # a build id's timestamp after the one being built from

RECIPE = """
name: Test Product
product: test_product
version: 24v1
env:
  VERSION_PREV: 23v4
inputs:
  datasets: []
config:
  fix: {type: bool, default: false, description: Fix it}
stage_config:
  builds.build:
    commands:
    - name: transform
      run: echo hi
      command_type: shell
    destination: edm.publishing.builds
exports:
  tables:
  - places
package:
  files:
  - {dataset: places, input: places, format: csv}
"""

# What the later recipe adds to the package section: a second file from the same table.
PARQUET_ENTRY = "  - {dataset: places, input: places, format: parquet}\n"


@pytest.fixture(autouse=True)
def build_env(monkeypatch):
    """Other tests' loads leave these set; a planned build derives its directories."""
    for var in ("BUILD_ENV_OUTPUT_DIR", "BUILD_ENV_ROOT_DIR"):
        monkeypatch.delenv(var, raising=False)


@pytest.fixture
def products_dir(tmp_path: Path) -> Path:
    (tmp_path / PRODUCT).mkdir()
    (tmp_path / PRODUCT / "recipe.yml").write_text(RECIPE)
    return tmp_path


def _transformed(products_dir: Path) -> run.PlannedBuild:
    """A planned build with what its transform writes: the parquet, and build metadata with
    dbt's results."""
    build = run.plan(
        BuildRequest(
            product=PRODUCT, version=None, recipe_file="recipe", config={"fix": True}
        ),
        products_dir=products_dir,
    )
    parquet = build.build_dir / "parquet" / "places.parquet"
    parquet.parent.mkdir(parents=True)
    pd.DataFrame({"name": ["a", "b"], "borough": [1, 2]}).to_parquet(parquet)
    (build.build_dir / "notes.txt").write_text("written by the transform")
    metadata.write_build_metadata(
        build.recipe(),
        build.build_dir,
        dbt_nodes=[DbtNodeResult(unique_id="model.p.places", status="success")],
    )
    return build


def _files(folder: Path) -> dict[str, bytes]:
    return {
        str(p.relative_to(folder)): p.read_bytes()
        for p in sorted(folder.rglob("*"))
        if p.is_file()
    }


def _later(monkeypatch):
    """Builds from here on start in a later minute than the one built from."""
    monkeypatch.setattr(build_plan, "make_build_id", lambda v: f"{LATER}-{v}")


def test_one_package_path_for_a_transform_and_a_build_from_it(
    products_dir: Path, monkeypatch
):
    source = _transformed(products_dir)
    source_package = run.package(source, source.build_dir)
    assert source_package is not None
    packaged = _files(source_package)
    source_output = _files(source.build_dir)
    assert "places/dataset_files/places.csv" in packaged

    _later(monkeypatch)
    build = run.from_build_folder(source.build_dir, products_dir=products_dir)
    package = run.package(build, build.build_dir)

    assert (build.build_id, build.version) == (f"{LATER}-24v1", "24v1")
    assert build.from_build == source.build_id
    assert package is not None and _files(package) == packaged
    # the same output, but for its lock file and metadata
    output = _files(build.build_dir)
    assert output.keys() == source_output.keys()
    for name in output.keys() - {"recipe.lock.yml", "build_metadata.json"}:
        assert output[name] == source_output[name], name


def test_the_lock_file_and_metadata(products_dir: Path, monkeypatch):
    source = _transformed(products_dir)
    source_recipe = source.recipe()
    # the recipe changes after the build: packaging takes the change, nothing else does
    recipe_file = products_dir / PRODUCT / "recipe.yml"
    recipe_file.write_text(
        RECIPE.replace("version: 24v1", "version: 25v1").replace(
            "default: false", "default: true"
        )
        + PARQUET_ENTRY
    )
    _later(monkeypatch)
    build = run.from_build_folder(source.build_dir, products_dir=products_dir)

    recipe = build.recipe()
    assert recipe.build_name == build.build_id
    assert recipe.version == "24v1"
    assert recipe.resolved_config == source_recipe.resolved_config == {"fix": True}
    assert recipe.env == source_recipe.env
    assert recipe.inputs == source_recipe.inputs
    assert recipe.exports == source_recipe.exports
    assert recipe.package and [f.format for f in recipe.package.files] == [
        "csv",
        "parquet",
    ]
    md = BuildMetadata.model_validate_json(
        (build.build_dir / "build_metadata.json").read_text()
    )
    assert md.from_build == source.build_id
    assert md.recipe.build_name == build.build_id
    assert md.version == "24v1"
    assert [n.unique_id for n in md.dbt_nodes or []] == ["model.p.places"]

    package = run.package(build, build.build_dir)
    assert package is not None
    assert "places/dataset_files/places.parquet" in _files(package)


def test_a_package_entry_for_a_table_the_build_didnt_export(
    products_dir: Path, monkeypatch
):
    source = _transformed(products_dir)
    (products_dir / PRODUCT / "recipe.yml").write_text(
        RECIPE + "  - {dataset: places, input: counts, format: csv}\n"
    )
    _later(monkeypatch)
    with pytest.raises(ValueError, match=r"package inputs \['counts'\]"):
        run.from_build_folder(source.build_dir, products_dir=products_dir)
    # the folder built from is untouched
    assert (source.build_dir / "parquet" / "places.parquet").is_file()


def test_a_build_from_a_build_of_this_minute_would_overwrite_it(products_dir: Path):
    source = _transformed(products_dir)
    with pytest.raises(ValueError, match="started this minute"):
        run.from_build_folder(source.build_dir, products_dir=products_dir)


def test_a_folder_without_a_lock_file(tmp_path: Path, products_dir: Path):
    with pytest.raises(FileNotFoundError, match="recipe.lock.yml"):
        run.from_build_folder(tmp_path, products_dir=products_dir)


def test_plan_refuses_a_request_from_a_build(products_dir: Path):
    with pytest.raises(ValueError, match="from_build"):
        run.plan(
            BuildRequest(
                product=PRODUCT,
                version=None,
                recipe_file="recipe",
                from_build=f"{LATER}-24v1",
            ),
            products_dir=products_dir,
        )


@pytest.fixture
def builds_store(create_buckets, monkeypatch):
    from dcpy.lifecycle import connector_registry
    from dcpy.lifecycle.stores import connectors
    from dcpy.utils import s3

    bucket = "from-build-builds"
    s3.client().create_bucket(Bucket=bucket)
    builds = connectors.create_builds_connector(
        conn_type="edm.publishing.builds", s3_bucket=bucket
    )
    connector_registry.connectors.register(builds, conn_type=builds.conn_type)
    monkeypatch.setenv("DCPY_BUILDS_CONNECTOR", builds.conn_type)
    return bucket


def test_from_build_pulls_the_build_from_the_builds_store(
    products_dir: Path, builds_store: str, monkeypatch
):
    source = _transformed(products_dir)
    run.upload(source, source.build_dir, run.package(source, source.build_dir))
    uploaded = _files(source.build_dir)

    _later(monkeypatch)
    request = BuildRequest(
        product=PRODUCT, version=None, recipe_file="recipe", from_build=source.build_id
    )
    build = run.from_build(request, products_dir=products_dir)

    assert build.from_build == source.build_id
    assert build.build_id == f"{LATER}-24v1"
    output = _files(build.build_dir)
    assert output.keys() == uploaded.keys()
    assert output["parquet/places.parquet"] == uploaded["parquet/places.parquet"]
    meta = json.loads(output["build_metadata.json"])
    assert meta["from_build"] == source.build_id

    # and it uploads as a build of its own, beside the one it's from
    run.upload(build, build.build_dir, run.package(build, build.build_dir))
    from dcpy.lifecycle.builds.artifacts import builds

    assert set(builds.list_builds(PRODUCT)) == {source.build_id, build.build_id}
    assert builds.get_build_metadata(PRODUCT, build.build_id).from_build == (
        source.build_id
    )


def test_from_build_of_a_missing_or_failed_build(
    products_dir: Path, builds_store: str, monkeypatch
):
    from dcpy.lifecycle.stores.models import LAYOUT
    from dcpy.utils import s3

    missing = BuildRequest(
        product=PRODUCT,
        version=None,
        recipe_file="recipe",
        from_build="20200101T0000-24v1",
    )
    with pytest.raises(FileNotFoundError, match="no build 20200101T0000-24v1"):
        run.from_build(missing, products_dir=products_dir)

    source = _transformed(products_dir)
    run.upload(source, source.build_dir)
    root = LAYOUT.build_root(PRODUCT, source.build_id)
    s3.client().put_object(
        Bucket=builds_store, Key=f"{root}/build/failed/run_results.json", Body=b"{}"
    )
    _later(monkeypatch)
    failed = BuildRequest(
        product=PRODUCT, version=None, recipe_file="recipe", from_build=source.build_id
    )
    with pytest.raises(ValueError, match="failed"):
        run.from_build(failed, products_dir=products_dir)

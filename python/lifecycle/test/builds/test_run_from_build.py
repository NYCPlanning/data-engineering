"""A build from an earlier build (run.from_build): a new build of the same version whose build/
is the earlier build's output, with a lock file taking the current recipe's package section
and stage config, and build_metadata.json naming the build it's from. Package and QA then run on
it as on any build's output. In a builds store on the local filesystem."""

import json
from pathlib import Path

import pandas as pd
import pytest

from dcpy.lifecycle import config as lifecycle_config
from dcpy.lifecycle.builds import metadata, run
from dcpy.lifecycle.builds import plan as build_plan
from dcpy.lifecycle.builds.models import BuildMetadata, DbtNodeResult
from dcpy.lifecycle.launch import BuildRequest
from dcpy.lifecycle.stores import locations

PRODUCT = "test_product"
BUILDS = "edm.publishing.builds"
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
def build_env(monkeypatch, tmp_path):
    for var in ("BUILD_ENV_OUTPUT_DIR", "BUILD_ENV_ROOT_DIR"):
        monkeypatch.delenv(var, raising=False)
    monkeypatch.setitem(
        lifecycle_config.CONF, "local_data_path", str(tmp_path / "data")
    )


@pytest.fixture
def builds_store(tmp_path, monkeypatch) -> Path:
    from dcpy.connectors.hybrid_pathed_storage import (
        PathedStorageConnector,
        StorageType,
    )
    from dcpy.lifecycle import connector_registry
    from dcpy.lifecycle.stores import connectors

    root = tmp_path / "store"
    builds = connectors.create_builds_connector(
        conn_type=BUILDS,
        storage=PathedStorageConnector.from_storage_kwargs(
            conn_type=BUILDS,
            storage_backend=StorageType.LOCAL,
            local_dir=root,
            _mkdir=True,
        ),
    )
    connector_registry.connectors.register(builds, conn_type=BUILDS)
    monkeypatch.setenv("DCPY_BUILDS_CONNECTOR", BUILDS)
    return root / "builds"


@pytest.fixture
def products_dir(tmp_path: Path) -> Path:
    (tmp_path / PRODUCT).mkdir()
    (tmp_path / PRODUCT / "recipe.yml").write_text(RECIPE)
    return tmp_path


def _transformed(products_dir: Path) -> locations.Location:
    """A build in the builds store, with what its transform writes: the parquet, and build
    metadata with dbt's results. Returns its build/."""
    planned = run.plan(
        BuildRequest(
            product=PRODUCT, version=None, recipe_file="recipe", config={"fix": True}
        ),
        products_dir=products_dir,
    )
    lock = locations.pull(planned.location) / run.LOCK_FILE
    recipe = build_plan.recipe_from_yaml(lock)
    output = run._empty_build_dir(recipe)
    output.mkdir(parents=True)
    (output / run.LOCK_FILE).write_bytes(lock.read_bytes())
    parquet = output / "parquet" / "places.parquet"
    parquet.parent.mkdir(parents=True)
    pd.DataFrame({"name": ["a", "b"], "borough": [1, 2]}).to_parquet(parquet)
    (output / "notes.txt").write_text("written by the transform")
    metadata.write_build_metadata(
        recipe,
        output,
        dbt_nodes=[DbtNodeResult(unique_id="model.p.places", status="success")],
    )
    return locations.push(run._location(recipe, "build"), output)


def _files(folder: Path) -> dict[str, bytes]:
    return {
        str(p.relative_to(folder)): p.read_bytes()
        for p in sorted(folder.rglob("*"))
        if p.is_file()
    }


def _later(monkeypatch):
    """Builds from here on start in a later minute than the one built from."""
    monkeypatch.setattr(build_plan, "make_build_id", lambda v: f"{LATER}-{v}")


def _from(source: locations.Location, products_dir: Path) -> run.Built:
    return run.from_build(
        BuildRequest(
            product=PRODUCT,
            version=None,
            recipe_file="recipe",
            from_build=source.build_id,
        ),
        products_dir=products_dir,
    )


def test_a_build_from_a_build(products_dir: Path, builds_store: Path, monkeypatch):
    source = _transformed(products_dir)
    source_files = _files(locations.pull(source))
    source_package = run.package(source, products_dir=products_dir)
    packaged = _files(locations.pull(source_package.location))
    assert "places/dataset_files/places.csv" in packaged
    assert source_package.datasets == {"places": source_package.location.at("places")}

    _later(monkeypatch)
    built = _from(source, products_dir)

    assert built.location == locations.location(
        BUILDS, PRODUCT, f"{LATER}-24v1", "build"
    )
    assert built.plan == built.location.model_copy(update={"stage": "plan"})
    assert built.from_build == source.build_id
    # its own build/ and plan/ in the store, beside the one it's from
    assert {p.name for p in (builds_store / PRODUCT).iterdir()} == {
        source.build_id,
        built.location.build_id,
    }
    root = builds_store / PRODUCT / built.location.build_id
    assert _files(root / "plan").keys() == {run.LOCK_FILE}
    # the same output, but for its lock file and metadata
    output = _files(root / "build")
    assert output.keys() == source_files.keys()
    for name in output.keys() - {run.LOCK_FILE, run.BUILD_METADATA_FILE}:
        assert output[name] == source_files[name], name
    assert output[run.LOCK_FILE] == _files(root / "plan")[run.LOCK_FILE]
    meta = json.loads(output[run.BUILD_METADATA_FILE])
    assert meta["from_build"] == source.build_id
    assert built.metadata.from_build == source.build_id

    # packaged into the same files
    package = run.package(built.location, products_dir=products_dir)
    assert package.location.build_id == built.location.build_id
    assert _files(locations.pull(package.location)) == packaged


def test_the_lock_file_and_metadata(
    products_dir: Path, builds_store: Path, monkeypatch
):
    source = _transformed(products_dir)
    source_recipe = build_plan.recipe_from_yaml(locations.pull(source) / run.LOCK_FILE)
    # the recipe changes after the build: packaging takes the change, nothing else does
    (products_dir / PRODUCT / "recipe.yml").write_text(
        RECIPE.replace("version: 24v1", "version: 25v1").replace(
            "default: false", "default: true"
        )
        + PARQUET_ENTRY
    )
    _later(monkeypatch)
    built = _from(source, products_dir)

    recipe = build_plan.recipe_from_yaml(locations.pull(built.plan) / run.LOCK_FILE)
    assert recipe.build_name == built.location.build_id
    assert recipe.version == "24v1"
    assert recipe.resolved_config == source_recipe.resolved_config == {"fix": True}
    assert recipe.env == source_recipe.env
    assert recipe.inputs == source_recipe.inputs
    assert recipe.exports == source_recipe.exports
    assert recipe.package and [f.format for f in recipe.package.files] == [
        "csv",
        "parquet",
    ]
    md = built.metadata
    assert md == BuildMetadata.model_validate_json(
        (locations.pull(built.location) / run.BUILD_METADATA_FILE).read_text()
    )
    assert md.from_build == source.build_id
    assert md.recipe.build_name == built.location.build_id
    assert md.version == "24v1"
    assert [n.unique_id for n in md.dbt_nodes or []] == ["model.p.places"]

    package = run.package(built.location, products_dir=products_dir)
    assert "places/dataset_files/places.parquet" in _files(
        locations.pull(package.location)
    )


def test_a_package_entry_for_a_table_the_build_didnt_export(
    products_dir: Path, builds_store: Path, monkeypatch
):
    source = _transformed(products_dir)
    (products_dir / PRODUCT / "recipe.yml").write_text(
        RECIPE + "  - {dataset: places, input: counts, format: csv}\n"
    )
    _later(monkeypatch)
    with pytest.raises(ValueError, match=r"package inputs \['counts'\]"):
        _from(source, products_dir)
    # the build built from is untouched
    assert (locations.pull(source) / "parquet" / "places.parquet").is_file()


def test_a_build_from_a_build_of_this_minute_would_overwrite_it(
    products_dir: Path, builds_store: Path
):
    source = _transformed(products_dir)
    with pytest.raises(ValueError, match="started this minute"):
        _from(source, products_dir)


def test_from_a_missing_or_failed_build(
    products_dir: Path, builds_store: Path, monkeypatch
):
    missing = locations.location(BUILDS, PRODUCT, "20200101T0000-24v1", "build")
    with pytest.raises(FileNotFoundError, match="no build 20200101T0000-24v1"):
        _from(missing, products_dir)

    source = _transformed(products_dir)
    failed = builds_store / PRODUCT / source.build_id / "build" / "failed"
    failed.mkdir()
    (failed / "run_results.json").write_text("{}")
    _later(monkeypatch)
    with pytest.raises(ValueError, match="failed"):
        _from(source, products_dir)


def test_qa_reads_the_build_and_its_packages(products_dir: Path, builds_store: Path):
    (products_dir / PRODUCT / "recipe.yml").write_text(
        RECIPE.replace(
            "    destination: edm.publishing.builds\n",
            "    destination: edm.publishing.builds\n"
            "  builds.qa:\n"
            "    commands:\n"
            "    - name: compare\n"
            '      run: ls "$BUILD_DIR/parquet" "$PACKAGE_DIR/places/dataset_files" '
            '> "$QA_DIR/seen.txt"\n'
            "      command_type: shell\n",
        )
    )
    build = _transformed(products_dir)
    package = run.package(build, products_dir=products_dir)
    qaed = run.qa(build, package.location, products_dir=products_dir)

    assert qaed.location == locations.location(BUILDS, PRODUCT, build.build_id, "qa")
    assert (qaed.build, qaed.package) == (build, package.location)
    seen = (builds_store / PRODUCT / build.build_id / "qa" / "seen.txt").read_text()
    assert "places.parquet" in seen and "places.csv" in seen

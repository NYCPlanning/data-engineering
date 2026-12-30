"""dcpy.lifecycle.builds.run: a build's stages, one call each. Each takes the locations it reads
and returns a receipt naming the one it wrote, in a builds store on the local filesystem."""

import importlib
import json
import os
import shutil
import sys
from pathlib import Path

import pytest

from dcpy.lifecycle import config as lifecycle_config
from dcpy.lifecycle.builds import config as build_config
from dcpy.lifecycle.builds import engine, run
from dcpy.lifecycle.launch import BuildRequest
from dcpy.lifecycle.stores import locations

PRODUCT = "test_product"
BUILDS = "edm.publishing.builds"

RECIPE = """
name: Test Product
product: test_product
version: 24v1
env:
  VERSION_PREV: 23v4
inputs:
  datasets: []
stage_config:
  builds.build:
    env:
      STAGE_VAR: stage
    commands:
    - name: transform
      run: env > "$BUILD_ENV_OUTPUT_DIR/env.txt" && pwd > "$BUILD_ENV_OUTPUT_DIR/cwd.txt"
      command_type: shell
    destination: edm.publishing.builds
"""


class FakeDatabases:
    """Build databases, as a house package registers them (engine.build_databases)."""

    def __init__(self, databases: dict[str, str | None]):
        self.databases = databases

    def database(self, product: str) -> str | None:
        if product not in self.databases:
            raise ValueError(f"{product} has no build database")
        return self.databases[product]

    def check_recipe(self, recipe, database) -> None:
        if (recipe.env or {}).get("BUILD_ENGINE_DB", database) != database:
            raise ValueError("the recipe sets BUILD_ENGINE_DB")


@pytest.fixture(autouse=True)
def build_env(monkeypatch, tmp_path):
    """Other tests' loads leave these set; a build derives its directories. Its lifecycle data
    (the build's folder, the store's cache) goes in the test's own dir."""
    for var in ("BUILD_ENV_OUTPUT_DIR", "BUILD_ENV_ROOT_DIR", "BUILD_ENGINE_DB"):
        monkeypatch.delenv(var, raising=False)
    monkeypatch.setitem(
        lifecycle_config.CONF, "local_data_path", str(tmp_path / "data")
    )
    yield
    engine.unregister_build_databases()


@pytest.fixture
def builds_store(tmp_path, monkeypatch) -> Path:
    """The builds store, a folder: the connector the recipe's stages push to. Returns where
    builds are in it."""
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


def _plan(products_dir: Path, **request) -> run.Planned:
    return run.plan(
        BuildRequest(product=PRODUCT, version=None, recipe_file="recipe", **request),
        products_dir=products_dir,
    )


def _built(products_dir: Path) -> tuple[run.Planned, run.Built]:
    planned = _plan(products_dir)
    loaded = run.load(planned.location, products_dir=products_dir)
    return planned, run.transform(planned.location, loaded, products_dir=products_dir)


def _files(folder: Path) -> set[str]:
    return {str(p.relative_to(folder)) for p in folder.rglob("*") if p.is_file()}


def _locked(location) -> run.Recipe:
    return run.build_plan.recipe_from_yaml(locations.pull(location) / "recipe.lock.yml")


def test_plan_pushes_the_lock_file(products_dir: Path, builds_store: Path):
    planned = _plan(products_dir)
    assert planned.version == "24v1"
    assert planned.build_id.endswith("-24v1")
    assert planned.location == locations.location(
        BUILDS, PRODUCT, planned.build_id, "plan"
    )
    assert planned.location.key == f"builds/{PRODUCT}/{planned.build_id}/plan"
    assert _files(builds_store / PRODUCT / planned.build_id) == {"plan/recipe.lock.yml"}
    assert planned.schema_name == f"{PRODUCT}_{planned.build_id.lower()}".replace(
        "-", "_"
    )
    assert planned.database is None
    # the build's local folder has it too, for the product's commands
    recipe = _locked(planned.location)
    assert recipe.build_name == planned.build_id
    local = build_config.get_recipe_build_dir(PRODUCT, "24v1", recipe)
    assert (local / "recipe.lock.yml").read_bytes() == (
        locations.pull(planned.location) / "recipe.lock.yml"
    ).read_bytes()


def test_planned_round_trips(products_dir: Path, builds_store: Path):
    """It's what an orchestrator passes between steps."""
    planned = _plan(products_dir)
    assert run.Planned.model_validate(planned.model_dump(mode="json")) == planned


def test_load_and_transform(products_dir: Path, builds_store: Path, monkeypatch):
    engine.register_build_databases(FakeDatabases({PRODUCT: "db-test"}))
    monkeypatch.setenv("BUILD_ENGINE_DB", "from-the-runner")
    cwd = Path.cwd()

    planned = _plan(products_dir)
    assert planned.database == "db-test"
    loaded = run.load(planned.location, products_dir=products_dir)
    assert loaded.plan == planned.location
    assert loaded.schema_name == planned.schema_name
    assert loaded.engine == engine.POSTGRES
    assert loaded.database == "db-test"
    built = run.transform(planned.location, loaded, products_dir=products_dir)

    assert built.location == locations.location(
        BUILDS, PRODUCT, planned.build_id, "build"
    )
    assert built.plan == planned.location
    pushed = builds_store / PRODUCT / planned.build_id / "build"
    assert {
        "recipe.lock.yml",
        "build_metadata.json",
        "source_data_versions.csv",
        "env.txt",
        "cwd.txt",
    } <= _files(pushed)
    # the build's environment and directory, for its commands only
    env = dict(
        line.split("=", 1)
        for line in (pushed / "env.txt").read_text().splitlines()
        if "=" in line
    )
    assert env["BUILD_ENGINE_DB"] == "db-test"
    assert env["STAGE_VAR"] == "stage"
    assert env["VERSION_PREV"] == "23v4"
    assert env["BUILD_ENGINE_SCHEMA"] == planned.schema_name
    assert not Path(env["DBT_TARGET_PATH"]).is_relative_to(env["BUILD_ENV_OUTPUT_DIR"])
    assert Path((pushed / "cwd.txt").read_text().strip()).resolve() == (
        (products_dir / PRODUCT).resolve()
    )
    assert os.environ["BUILD_ENGINE_DB"] == "from-the-runner"
    assert "STAGE_VAR" not in os.environ
    assert Path.cwd() == cwd
    # its receipt: build_metadata.json, with load's
    assert built.metadata.version == "24v1"
    assert built.metadata.recipe.build_name == planned.build_id
    assert built.metadata.load_result == loaded.result
    assert json.loads((pushed / "build_metadata.json").read_text())["load_result"]
    assert run.Built.model_validate(built.model_dump(mode="json")) == built


def test_a_product_not_on_postgres_runs_without_a_database(
    products_dir: Path, builds_store: Path, monkeypatch
):
    engine.register_build_databases(FakeDatabases({PRODUCT: None}))
    monkeypatch.setenv("BUILD_ENGINE_DB", "from-the-runner")
    _, built = _built(products_dir)
    env = (locations.pull(built.location) / "env.txt").read_text()
    assert "BUILD_ENGINE_DB=" not in env


def test_plan_fails_a_product_without_its_database(
    products_dir: Path, builds_store: Path
):
    engine.register_build_databases(FakeDatabases({}))
    with pytest.raises(ValueError, match="no build database"):
        _plan(products_dir)
    assert not builds_store.exists()


def test_plan_fails_a_recipe_setting_another_database(
    products_dir: Path, builds_store: Path
):
    engine.register_build_databases(FakeDatabases({PRODUCT: "db-test"}))
    (products_dir / PRODUCT / "recipe.yml").write_text(
        RECIPE.replace("  VERSION_PREV", "  BUILD_ENGINE_DB: other\n  VERSION_PREV")
    )
    with pytest.raises(ValueError, match="sets BUILD_ENGINE_DB"):
        _plan(products_dir)
    assert not builds_store.exists()


def test_transform_takes_the_plan_it_loaded(products_dir: Path, builds_store: Path):
    planned = _plan(products_dir)
    loaded = run.load(planned.location, products_dir=products_dir)
    other = planned.location.model_copy(update={"build_id": "20200101T0000-24v1"})
    with pytest.raises(ValueError, match="was loaded"):
        run.transform(other, loaded, products_dir=products_dir)


def test_package_and_qa_are_empty_for_recipes_without_them(
    products_dir: Path, builds_store: Path
):
    planned, built = _built(products_dir)
    packaged = run.package(built.location, products_dir=products_dir)
    assert packaged.location.empty and packaged.location.stage == "package"
    assert packaged.build == built.location
    assert packaged.datasets == {}
    assert "no package section" in packaged.note
    qaed = run.qa(built.location, packaged.location, products_dir=products_dir)
    assert qaed.location.empty and "no QA stage" in qaed.note
    assert _files(locations.pull(qaed.location)) == set()
    # nothing pushed for them
    build_root = builds_store / PRODUCT / planned.build_id
    assert sorted(p.name for p in build_root.iterdir()) == ["build", "plan"]


def test_a_pull_reads_the_cache_where_it_was_pushed(
    products_dir: Path, builds_store: Path, tmp_path: Path
):
    planned = _plan(products_dir)
    in_store = builds_store / PRODUCT / planned.build_id / "plan"
    cached = locations.pull(planned.location)
    assert not cached.is_relative_to(builds_store)
    lock = (in_store / "recipe.lock.yml").read_bytes()
    shutil.rmtree(in_store)
    # still there: pushed from this machine
    assert _files(locations.pull(planned.location)) == {"recipe.lock.yml"}

    # another machine (another data dir) downloads it
    in_store.mkdir()
    (in_store / "recipe.lock.yml").write_bytes(lock)
    lifecycle_config.CONF["local_data_path"] = str(tmp_path / "elsewhere")
    pulled = locations.pull(planned.location)
    assert pulled.is_relative_to(tmp_path / "elsewhere")
    assert (pulled / "recipe.lock.yml").read_bytes() == lock


def test_pulling_a_missing_stage(products_dir: Path, builds_store: Path):
    planned = _plan(products_dir)
    missing = planned.location.model_copy(update={"stage": "qa"})
    with pytest.raises(FileNotFoundError, match="has no qa/"):
        locations.pull(missing)


def test_plan_starts_from_an_empty_build_dir(products_dir: Path, builds_store: Path):
    recipe = _locked(_plan(products_dir).location)
    stale = build_config.get_recipe_build_dir(PRODUCT, "24v1", recipe) / "stale.txt"
    stale.write_text("from an earlier build")
    _plan(products_dir)
    assert not stale.exists()


def test_plan_applies_the_requests_config(products_dir: Path, builds_store: Path):
    from dcpy.lifecycle.builds import recipe_config

    (products_dir / PRODUCT / "recipe.yml").write_text(
        RECIPE
        + """
config:
  fix: {type: bool, default: false, description: Fix it}
  n: {type: int, default: 1, description: How many}
"""
    )
    planned = _plan(products_dir, config={"fix": True})
    assert planned.config == {"fix": True}
    locked = _locked(planned.location)
    assert locked.resolved_config == {"fix": True, "n": 1}
    assert json.loads(run._stage_env(locked, PRODUCT)["DBT_VARS"] or "") == {
        "fix": True,
        "n": 1,
    }

    with pytest.raises(recipe_config.ConfigError, match="'n' must be a int"):
        _plan(products_dir, config={"n": "2"})


def test_plan_refuses_a_request_from_a_build(products_dir: Path, builds_store: Path):
    with pytest.raises(ValueError, match="from_build"):
        _plan(products_dir, from_build="20200101T0000-24v1")


def test_in_build_imports_the_products_modules(tmp_path: Path, monkeypatch):
    """A recipe's preprocessors are the product's own modules, e.g. facdb.pipelines.dispatch."""
    (tmp_path / "productmod_for_test").mkdir()
    (tmp_path / "productmod_for_test" / "__init__.py").write_text("X = 1\n")
    monkeypatch.setattr(run, "_stage_env", lambda recipe, product: {})
    # as a run worker has it: the current directory isn't on the path
    monkeypatch.setattr(sys, "path", [p for p in sys.path if p not in ("", ".")])
    saved = list(sys.path)

    with run._in_build(None, tmp_path):  # type: ignore[arg-type]
        assert importlib.import_module("productmod_for_test").X == 1

    assert sys.path == saved


def test_stage_env_has_build_engine(
    products_dir: Path, builds_store: Path, monkeypatch
):
    """Load runs a recipe's preprocessors, which can read BUILD_ENGINE (facdb does)."""
    engine.register_build_databases(FakeDatabases({PRODUCT: "db-test"}))
    monkeypatch.setenv("BUILD_ENGINE_SERVER", "postgresql://u:p@host:5432")
    planned = _plan(products_dir)
    _, recipe = run._pulled_recipe(planned.location)

    env = run._stage_env(recipe, PRODUCT)

    assert env["BUILD_ENGINE"] == (
        "postgresql://u:p@host:5432/db-test"
        f"?options=--search_path%3D{planned.schema_name},public"
    )

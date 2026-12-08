"""dcpy.lifecycle.builds.run: a build's stages, one call each."""

from pathlib import Path

import pytest

from dcpy.lifecycle.builds import config as build_config
from dcpy.lifecycle.builds import run
from dcpy.lifecycle.launch import BuildRequest

RECIPE = """
name: Test Product
product: test_product
version: 24v1
env:
  BUILD_ENGINE_DB: db-test
  VERSION_PREV: 23v4
inputs:
  datasets: []
stage_config:
  builds.build:
    env:
      STAGE_VAR: stage
    commands:
    - name: transform
      run: echo hi
      command_type: shell
    destination: edm.publishing.builds
"""


@pytest.fixture(autouse=True)
def build_env(monkeypatch):
    """Other tests' loads leave these set; a planned build derives its directories."""
    for var in ("BUILD_ENV_OUTPUT_DIR", "BUILD_ENV_ROOT_DIR"):
        monkeypatch.delenv(var, raising=False)


@pytest.fixture
def products_dir(tmp_path: Path) -> Path:
    (tmp_path / "test_product").mkdir()
    (tmp_path / "test_product" / "recipe.yml").write_text(RECIPE)
    return tmp_path


@pytest.fixture
def planned(products_dir: Path) -> run.PlannedBuild:
    return run.plan(
        BuildRequest(product="test_product", version=None, recipe_file="recipe"),
        products_dir=products_dir,
    )


def test_plan_writes_the_lock_file_to_the_build_dir(planned: run.PlannedBuild):
    recipe = planned.recipe()
    assert planned.version == "24v1"
    assert planned.build_id.endswith("-24v1")
    assert recipe.build_name == planned.build_id
    assert Path(planned.lock_path) == (
        build_config.get_recipe_build_dir("test_product", "24v1", recipe)
        / "recipe.lock.yml"
    )
    assert Path(planned.lock_path).is_file()


def test_planned_build_round_trips(planned: run.PlannedBuild):
    """It's what an orchestrator passes between steps."""
    assert run.PlannedBuild.model_validate(planned.model_dump()) == planned


def test_stage_env(planned: run.PlannedBuild):
    env = run.stage_env(planned)
    build_dir = Path(planned.lock_path).parent
    assert env["BUILD_ENGINE_DB"] == "db-test"
    assert env["STAGE_VAR"] == "stage"
    assert env["BUILD_ENGINE_SCHEMA"] == planned.schema_name
    assert planned.schema_name == f"test_product_{planned.build_id.lower()}".replace(
        "-", "_"
    )
    assert env["BUILD_ENV_OUTPUT_DIR"] == str(build_dir)
    assert not Path(env["DBT_TARGET_PATH"]).is_relative_to(build_dir)


def test_package_and_qa_skip_recipes_without_them(planned: run.PlannedBuild):
    assert run.package(planned) is None
    assert run.qa(planned) is None


def test_plan_starts_from_an_empty_build_dir(products_dir: Path):
    request = BuildRequest(product="test_product", version=None, recipe_file="recipe")
    first = run.plan(request, products_dir=products_dir)
    stale = Path(first.lock_path).parent / "target" / "stale.txt"
    stale.parent.mkdir(parents=True)
    stale.write_text("from an earlier build")
    second = run.plan(request, products_dir=products_dir)
    assert Path(second.lock_path).is_file()
    assert not stale.exists()

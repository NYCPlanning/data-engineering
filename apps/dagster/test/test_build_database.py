"""The build job's BUILD_ENGINE_DB: every stage runs with the product's build database from
dcpy/gde/postgres_schemas.yml, whatever the runner's env says; a product that isn't on Postgres
runs with none; plan fails a Postgres product the yml doesn't list, and a recipe that names
another database."""

import functools
import os
from pathlib import Path
from types import SimpleNamespace

import pytest
from builds.jobs import build_job, run_config
from dagster import DagsterInstance

from dcpy.gde import postgres_schemas
from dcpy.lifecycle.builds import run
from dcpy.lifecycle.launch import BuildRequest

BUILD_ID = "20261205T1432-24Q3"
STAGES = ["load", "transform", "package", "qa"]


@pytest.fixture
def seen(monkeypatch, tmp_path):
    """Each stage's BUILD_ENGINE_DB. The runner's env has a stale one. `seen.recipe_env` is the
    env the planned recipe sets."""
    monkeypatch.setenv("BUILD_ENGINE_DB", "from-the-runner")
    calls: dict = {}
    recipe_env: dict = {}

    def plan(request: BuildRequest, **_):
        lock = tmp_path / "recipe.lock.yml"
        lock.write_text(
            f"name: t\nproduct: {request.product}\nversion: 24Q3\ninputs: {{}}\n"
            f"env: {recipe_env}\n"
        )
        return run.PlannedBuild(
            product=request.product,
            build_id=BUILD_ID,
            version="24Q3",
            lock_path=str(lock),
            # the product's folder, which names its build database
            product_path=str(tmp_path / request.product),
        )

    def stage(name, result):
        def call(build, *args):
            calls[name] = os.environ.get("BUILD_ENGINE_DB")
            return result

        return call

    monkeypatch.setattr(run, "plan", plan)
    monkeypatch.setattr(run, "load", stage("load", SimpleNamespace(datasets=[])))
    monkeypatch.setattr(run, "transform", stage("transform", Path("/tmp/out")))
    monkeypatch.setattr(run, "package", stage("package", None))
    monkeypatch.setattr(run, "qa", stage("qa", None))
    return SimpleNamespace(calls=calls, recipe_env=recipe_env)


def _execute(product: str):
    return build_job.execute_in_process(
        run_config=run_config("build", BuildRequest(product=product)),
        instance=DagsterInstance.ephemeral(),
        op_selection=["build_request", "plan", *STAGES],
        raise_on_error=False,
    )


def _failure(result) -> str:
    [failure] = [e for e in result.all_events if e.event_type_value == "STEP_FAILURE"]
    assert failure.step_key == "plan"
    return failure.event_specific_data.error.message


def test_stages_get_the_listed_database(seen):
    result = _execute("developments")
    assert result.success
    assert seen.calls == {s: "devdb" for s in STAGES}
    assert result.output_for_node("plan")["product"] == "developments"


def test_a_product_not_on_postgres_gets_none(seen):
    result = _execute("cscl")
    assert result.success
    assert seen.calls == {s: None for s in STAGES}


def test_an_unlisted_postgres_product_fails_in_plan(seen, monkeypatch, tmp_path):
    products = tmp_path / "products"
    (products / "newdb").mkdir(parents=True)
    (products / "newdb" / "profiles.yml").write_text(
        "p:\n  outputs:\n    dev:\n      type: postgres\n"
    )
    monkeypatch.setattr(
        postgres_schemas,
        "build_database",
        functools.partial(postgres_schemas.build_database, products_dir=products),
    )
    result = _execute("newdb")
    assert not result.success
    assert "postgres_schemas.yml" in _failure(result)
    assert seen.calls == {}


def test_a_recipe_naming_another_database_fails_in_plan(seen):
    seen.recipe_env["BUILD_ENGINE_DB"] = "db-template"
    result = _execute("template")
    assert not result.success
    assert "db-template" in _failure(result)
    assert seen.calls == {}

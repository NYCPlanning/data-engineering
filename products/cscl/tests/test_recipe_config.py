"""recipe.yml's `config:` declares dbt_project.yml's boolean vars, and the build passes them to
dbt. Planning checks the defaults too, but CSCL isn't planned in CI."""

import json
import os
import re
import stat
from pathlib import Path

import pytest
import yaml

from dcpy.lifecycle.builds import build, plan, recipe_config

PRODUCT = Path(__file__).parent.parent
DBT_STAGES = ["builds.build", "builds.qa"]


@pytest.fixture(scope="module")
def recipe():
    return plan.recipe_from_yaml(PRODUCT / "recipe.yml", vars={})


@pytest.fixture(scope="module")
def dbt_vars():
    return recipe_config.dbt_vars(PRODUCT)


def test_declared_defaults_match_dbt_project(recipe, dbt_vars):
    recipe_config.check_dbt_vars(recipe.config, dbt_vars)
    assert set(recipe.config) <= set(dbt_vars)


def test_planning_resolves_the_config(recipe):
    """Planning's own config step, drift check included (the rest of planning reads S3)."""
    planned = recipe.model_copy(deep=True)
    plan._resolve_config(planned, PRODUCT / "recipe.yml", None)
    assert planned.resolved_config == {key: False for key in recipe.config}


def test_every_boolean_dbt_var_is_declared(recipe, dbt_vars):
    booleans = {k for k, v in dbt_vars.items() if isinstance(v, bool)}
    assert booleans == set(recipe.config)


def test_flags_name_their_issue(recipe):
    for key, declaration in recipe.config.items():
        if key.startswith("qa_"):
            continue
        assert re.match(r"CSCL-[A-Z]+-\d+: ", declaration.description), key


def _dbt_commands(recipe):
    return [
        cmd
        for stage in DBT_STAGES
        for cmd in recipe.stage_config[stage].commands
        if cmd.run.startswith("dbt ") and cmd.run != "dbt deps"
    ]


def test_dbt_commands_pass_the_config(recipe):
    commands = _dbt_commands(recipe)
    assert {c.name for c in commands} == {
        "dbt_seed",
        "dbt_run",
        "dbt_test",
        "qa_models",
    }
    for cmd in commands:
        assert cmd.run.endswith('--vars "$DBT_VARS"'), cmd.name


@pytest.fixture
def restore_environ():
    saved = dict(os.environ)
    yield
    os.environ.clear()
    os.environ.update(saved)


@pytest.mark.usefixtures("restore_environ")
def test_dbt_commands_get_the_resolved_config(recipe, tmp_path, monkeypatch):
    """Runs each dbt command the way a build does, with a stand-in `dbt` that records the
    --vars it was given. (The build sets env vars of its own, so the environment is restored
    after.)"""
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    fake = bin_dir / "dbt"
    fake.write_text(
        '#!/bin/sh\nwhile [ "$#" -gt 0 ]; do\n'
        '  if [ "$1" = "--vars" ]; then printf "%s" "$2" > "$DBT_VARS_OUT"; fi\n'
        "  shift\ndone\n"
    )
    fake.chmod(fake.stat().st_mode | stat.S_IEXEC)
    monkeypatch.setenv("PATH", f"{bin_dir}{os.pathsep}{os.environ['PATH']}")
    monkeypatch.setenv("BUILD_ENV_ROOT_DIR", str(tmp_path / "builds"))
    for var in ("BUILD_ENV_OUTPUT_DIR", "DBT_VARS"):
        monkeypatch.delenv(var, raising=False)

    planned = recipe.model_copy(deep=True)
    planned.resolved_config = recipe_config.resolve(
        recipe.config, {"fix_boe_lgc_pointer": True}
    )
    lock = tmp_path / "recipe.lock.yml"
    lock.write_text(yaml.safe_dump(planned.model_dump(mode="json")))

    for cmd in _dbt_commands(recipe):
        out = tmp_path / f"{cmd.name}.json"
        monkeypatch.setenv("DBT_VARS_OUT", str(out))
        stage = next(s for s in DBT_STAGES if cmd in recipe.stage_config[s].commands)
        build.run_single_command(PRODUCT, lock, cmd.name, stage_key=stage)
        passed = json.loads(out.read_text())
        assert passed == planned.resolved_config, cmd.name
        assert passed["fix_boe_lgc_pointer"] is True


def test_dbt_reads_the_config_as_vars(recipe):
    from dbt.config.utils import parse_cli_vars

    resolved = recipe_config.resolve(recipe.config)
    env = recipe_config.env(recipe.model_copy(update={"resolved_config": resolved}))
    assert parse_cli_vars(env["DBT_VARS"]) == resolved

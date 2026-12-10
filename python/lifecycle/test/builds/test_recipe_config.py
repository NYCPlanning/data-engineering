import json
import os
from pathlib import Path

import pytest
import yaml
from pydantic import ValidationError

from dcpy.lifecycle.builds import build, plan, recipe_config, run
from dcpy.lifecycle.builds.models import (
    BuildMetadata,
    ConfigDeclaration,
    Recipe,
)

DECLARATIONS = {
    "fix_thing": {"type": "bool", "default": False, "description": "Fix the thing"},
    "buffer_ft": {"type": "int", "default": 2, "description": "Buffer, in feet"},
    "order_by": {"type": "str", "default": "id", "description": "Sort column"},
    "tolerance_ft": {"type": "float", "default": 0.5, "description": "Tolerance"},
    "mode": {
        "type": "choice",
        "default": "fast",
        "options": ["fast", "slow"],
        "description": "How hard to try",
    },
}


def _declarations(raw: dict | None = None) -> dict[str, ConfigDeclaration]:
    return {
        k: ConfigDeclaration.model_validate(v) for k, v in (raw or DECLARATIONS).items()
    }


def _recipe(**extra) -> dict:
    return {
        "name": "Tester",
        "product": "db-test",
        "version": "24v1",
        # set so planning doesn't look up the previous version
        "env": {"VERSION_PREV": "23v1"},
        "inputs": {"datasets": []},
        **extra,
    }


def _write(path: Path, content: dict | str) -> Path:
    path.write_text(content if isinstance(content, str) else yaml.safe_dump(content))
    return path


@pytest.fixture(autouse=True)
def _restore_environ():
    saved = dict(os.environ)
    yield
    os.environ.clear()
    os.environ.update(saved)


### declarations
@pytest.mark.parametrize(
    "declaration, match",
    [
        ({"type": "bool", "default": 1, "description": "x"}, "isn't a bool"),
        ({"type": "int", "default": True, "description": "x"}, "isn't a int"),
        ({"type": "int", "default": "2", "description": "x"}, "isn't a int"),
        ({"type": "str", "default": 2, "description": "x"}, "isn't a str"),
        ({"type": "choice", "default": "a", "description": "x"}, "needs `options`"),
        (
            {"type": "choice", "default": "c", "options": ["a"], "description": "x"},
            "isn't one of the options",
        ),
        (
            {"type": "bool", "default": True, "options": [True], "description": "x"},
            "`options` is for choice",
        ),
        ({"type": "bool", "default": True, "description": ""}, "one non-empty line"),
        ({"type": "bool", "default": True, "description": "a\nb"}, "one non-empty"),
        # a float's default is written as one (1.0), as dbt_project.yml has it
        ({"type": "float", "default": 1, "description": "x"}, "isn't a float"),
        ({"type": "float", "default": "1.0", "description": "x"}, "isn't a float"),
        ({"type": "list", "default": [], "description": "x"}, "type"),
        ({"type": "bool", "default": True}, "description"),
    ],
)
def test_invalid_declarations(declaration, match):
    with pytest.raises(ValidationError, match=match):
        ConfigDeclaration.model_validate(declaration)


def test_declarations_from_yaml_keep_their_types():
    raw = yaml.safe_load(
        """
a: {type: bool, default: false, description: x}
b: {type: int, default: 3, description: x}
c: {type: str, default: "3", description: x}
d: {type: choice, default: 2, options: [1, 2], description: x}
e: {type: float, default: 0.0003, description: x}
f: {type: float, default: 2.0, description: x}
"""
    )
    declarations = _declarations(raw)
    assert [type(d.default) for d in declarations.values()] == [
        bool,
        int,
        str,
        int,
        float,
        float,
    ]


### resolution
def test_resolve_defaults():
    assert recipe_config.resolve(_declarations()) == {
        "fix_thing": False,
        "buffer_ft": 2,
        "order_by": "id",
        "tolerance_ft": 0.5,
        "mode": "fast",
    }


def test_resolve_float_overrides():
    declarations = _declarations()
    assert (
        recipe_config.resolve(declarations, {"tolerance_ft": 0.25})["tolerance_ft"]
        == 0.25
    )
    # JSON writes 2.0 as 2: an int override of a float is taken, as a float
    resolved = recipe_config.resolve(declarations, {"tolerance_ft": 2})
    assert resolved["tolerance_ft"] == 2.0
    assert isinstance(resolved["tolerance_ft"], float)
    with pytest.raises(recipe_config.ConfigError, match="must be a float"):
        recipe_config.resolve(declarations, {"tolerance_ft": True})
    with pytest.raises(recipe_config.ConfigError, match="must be a float"):
        recipe_config.resolve(declarations, {"tolerance_ft": "0.1"})


def test_resolve_overrides():
    resolved = recipe_config.resolve(
        _declarations(), {"fix_thing": True, "mode": "slow"}
    )
    assert resolved["fix_thing"] is True
    assert resolved["mode"] == "slow"
    assert resolved["buffer_ft"] == 2


@pytest.mark.parametrize(
    "overrides, match",
    [
        ({"nope": True}, "'nope' isn't declared"),
        ({"fix_thing": "true"}, "'fix_thing' must be a bool"),
        ({"fix_thing": 1}, "'fix_thing' must be a bool"),
        ({"buffer_ft": True}, "'buffer_ft' must be a int"),
        ({"buffer_ft": 2.5}, "'buffer_ft' must be a int"),
        ({"order_by": 3}, "'order_by' must be a str"),
        ({"mode": "medium"}, r"'mode' must be one of \['fast', 'slow'\]"),
    ],
)
def test_resolve_rejects_bad_overrides(overrides, match):
    with pytest.raises(recipe_config.ConfigError, match=match):
        recipe_config.resolve(_declarations(), overrides)


def test_non_defaults():
    declarations = _declarations()
    values = recipe_config.resolve(declarations, {"buffer_ft": 5})
    assert recipe_config.non_defaults(declarations, values) == {"buffer_ft": 5}
    assert recipe_config.non_defaults(declarations, {"buffer_ft": 2}) == {}


def test_parse_overrides():
    assert recipe_config.parse_overrides(
        _declarations(),
        [
            "fix_thing=true",
            "buffer_ft=7",
            "order_by=a=b",
            "mode=slow",
            "tolerance_ft=1",
        ],
    ) == {
        "fix_thing": True,
        "buffer_ft": 7,
        "order_by": "a=b",
        "mode": "slow",
        "tolerance_ft": 1.0,
    }


@pytest.mark.parametrize(
    "pair, match",
    [
        ("fix_thing", "Expected key=value"),
        ("nope=1", "'nope' isn't declared"),
        ("fix_thing=maybe", "isn't a bool"),
        ("buffer_ft=two", "isn't an int"),
        ("mode=medium", "isn't one of"),
    ],
)
def test_parse_overrides_rejects(pair, match):
    with pytest.raises(recipe_config.ConfigError, match=match):
        recipe_config.parse_overrides(_declarations(), [pair])


### dbt drift
def test_check_dbt_vars_passes_when_in_step():
    recipe_config.check_dbt_vars(
        _declarations(),
        {
            "fix_thing": False,
            "buffer_ft": 2,
            "order_by": "id",
            "tolerance_ft": 0.5,
            "mode": "fast",
            "version": "{{ env_var('VERSION') }}",
        },
    )


def test_check_dbt_vars_ignores_undeclared_dbt_vars():
    recipe_config.check_dbt_vars(
        _declarations(),
        {"undeclared": 5, "scopes": [["1", "2"]], "noise_ft": 1.0},
    )


def test_check_dbt_vars_allows_declared_keys_dbt_doesnt_use():
    recipe_config.check_dbt_vars(_declarations(), {})


@pytest.mark.parametrize(
    "dbt_vars, match",
    [
        ({"fix_thing": True}, "'fix_thing' defaults to False in the recipe but True"),
        # a bool isn't an int, though they compare equal
        ({"fix_thing": 0}, "'fix_thing' defaults to False"),
        ({"buffer_ft": 2.0}, "'buffer_ft' defaults to 2"),
        ({"tolerance_ft": 0.25}, "'tolerance_ft' defaults to 0.5"),
        ({"order_by": "name"}, "'order_by' defaults to 'id'"),
    ],
)
def test_check_dbt_vars_drift(dbt_vars, match):
    with pytest.raises(recipe_config.ConfigError, match=match):
        recipe_config.check_dbt_vars(_declarations(), dbt_vars)


def test_dbt_vars_reads_the_project(tmp_path):
    assert recipe_config.dbt_vars(tmp_path) is None
    _write(tmp_path / "dbt_project.yml", {"name": "p"})
    assert recipe_config.dbt_vars(tmp_path) == {}
    _write(tmp_path / "dbt_project.yml", {"name": "p", "vars": {"a": 1}})
    assert recipe_config.dbt_vars(tmp_path) == {"a": 1}


### planning
def test_plan_without_config_is_untouched(tmp_path):
    path = _write(tmp_path / "recipe.yml", _recipe())
    _write(tmp_path / "dbt_project.yml", {"vars": {"fix_thing": True}})
    recipe = plan.plan_recipe(path)
    assert recipe.config == {}
    assert recipe.resolved_config is None
    assert recipe_config.env(recipe) == {}


def test_plan_without_config_rejects_overrides(tmp_path):
    path = _write(tmp_path / "recipe.yml", _recipe())
    with pytest.raises(recipe_config.ConfigError, match="'a' isn't declared"):
        plan.plan_recipe(path, config_overrides={"a": True})


def test_plan_resolves_config_into_the_lock_file(tmp_path):
    path = _write(tmp_path / "recipe.yml", _recipe(config=DECLARATIONS))
    recipe = plan.plan_recipe(path, config_overrides={"buffer_ft": 9})
    assert recipe.resolved_config == {
        "fix_thing": False,
        "buffer_ft": 9,
        "order_by": "id",
        "tolerance_ft": 0.5,
        "mode": "fast",
    }

    lock = plan.generate_lock_file(path, recipe, output_path=tmp_path / "x.lock.yml")
    locked = plan.recipe_from_yaml(lock)
    assert locked.resolved_config == recipe.resolved_config
    assert locked.config == recipe.config


def test_plan_rejects_bad_overrides(tmp_path):
    path = _write(tmp_path / "recipe.yml", _recipe(config=DECLARATIONS))
    with pytest.raises(recipe_config.ConfigError, match="'fix_thing' must be a bool"):
        plan.plan_recipe(path, config_overrides={"fix_thing": "yes"})


def test_plan_checks_dbt_project_vars(tmp_path):
    path = _write(tmp_path / "recipe.yml", _recipe(config=DECLARATIONS))
    _write(
        tmp_path / "dbt_project.yml",
        {"vars": {"fix_thing": True, "version": "{{ env_var('VERSION') }}"}},
    )
    with pytest.raises(recipe_config.ConfigError, match="'fix_thing' defaults to"):
        plan.plan_recipe(path)

    # undeclared dbt vars are ignored
    _write(tmp_path / "dbt_project.yml", {"vars": {"fix_thing": False, "x": 1}})
    assert plan.plan_recipe(path).resolved_config


def test_base_recipe_merges_config(tmp_path):
    _write(tmp_path / "base.yml", _recipe(config=DECLARATIONS))
    child = {
        "fix_thing": {"type": "bool", "default": True, "description": "Child's"},
        "extra": {"type": "int", "default": 1, "description": "Child only"},
    }
    path = _write(
        tmp_path / "recipe.yml", _recipe(base_recipe="base.yml", config=child)
    )
    recipe = plan.plan_recipe(path)
    assert set(recipe.config) == {*DECLARATIONS, "extra"}
    assert recipe.config["fix_thing"].description == "Child's"
    assert recipe.resolved_config is not None
    assert recipe.resolved_config["fix_thing"] is True
    assert recipe.resolved_config["mode"] == "fast"


def test_base_recipe_config_applies_to_a_child_without_one(tmp_path):
    _write(tmp_path / "base.yml", _recipe(config=DECLARATIONS))
    path = _write(tmp_path / "recipe.yml", _recipe(base_recipe="base.yml"))
    recipe = plan.plan_recipe(path, config_overrides={"mode": "slow"})
    assert recipe.resolved_config is not None
    assert recipe.resolved_config["mode"] == "slow"


### build env and metadata
def _planned_recipe(tmp_path, **overrides) -> Recipe:
    path = _write(tmp_path / "recipe.yml", _recipe(config=DECLARATIONS))
    return plan.plan_recipe(path, config_overrides=overrides)


def test_env_is_dbt_vars_json(tmp_path):
    recipe = _planned_recipe(tmp_path, fix_thing=True)
    env = recipe_config.env(recipe)
    assert json.loads(env["DBT_VARS"]) == recipe.resolved_config


def test_build_sets_and_clears_dbt_vars(tmp_path):
    recipe = _planned_recipe(tmp_path, fix_thing=True)
    build._set_config_env(recipe)
    assert json.loads(os.environ["DBT_VARS"])["fix_thing"] is True

    build._set_config_env(Recipe.model_validate(_recipe()))
    assert "DBT_VARS" not in os.environ


def test_build_commands_get_dbt_vars(tmp_path):
    out = tmp_path / "vars.json"
    stages = {
        "builds.build": {
            "commands": [{"name": "dump", "run": f"printenv DBT_VARS > {out}"}]
        }
    }
    path = _write(
        tmp_path / "recipe.yml", _recipe(config=DECLARATIONS, stage_config=stages)
    )
    recipe = plan.plan_recipe(path, config_overrides={"buffer_ft": 4})
    lock = plan.generate_lock_file(
        path, recipe, output_path=tmp_path / "recipe.lock.yml"
    )
    build.run_single_command(tmp_path, lock, "dump")
    assert json.loads(out.read_text())["buffer_ft"] == 4


def test_stage_env_has_dbt_vars(tmp_path):
    recipe = _planned_recipe(tmp_path, mode="slow")
    lock = plan.generate_lock_file(
        tmp_path / "recipe.yml", recipe, output_path=tmp_path / "recipe.lock.yml"
    )
    planned = run.PlannedBuild(
        product="db-test",
        build_id="20260101T0000-24v1",
        version="24v1",
        lock_path=str(lock),
        product_path=str(tmp_path),
    )
    assert json.loads(run.stage_env(planned)["DBT_VARS"])["mode"] == "slow"


def test_build_metadata_carries_resolved_config(tmp_path):
    from dcpy.lifecycle.builds import metadata

    recipe = _planned_recipe(tmp_path, order_by="name")
    metadata.write_build_metadata(recipe, tmp_path / "out")
    md = BuildMetadata.model_validate_json(
        (tmp_path / "out" / "build_metadata.json").read_text()
    )
    assert md.recipe.resolved_config is not None
    assert md.recipe.resolved_config["order_by"] == "name"
    assert md.recipe.config["order_by"].default == "id"


### build requests
def test_declared_config_merges_the_base(tmp_path):
    _write(tmp_path / "base.yml", _recipe(config=DECLARATIONS))
    child = {"extra": {"type": "int", "default": 1, "description": "Child only"}}
    path = _write(
        tmp_path / "recipe.yml", _recipe(base_recipe="base.yml", config=child)
    )
    assert set(plan.declared_config(path) or {}) == {*DECLARATIONS, "extra"}
    assert plan.declared_config(_write(tmp_path / "plain.yml", _recipe())) is None


def test_declared_config_leaves_templates_unrendered(tmp_path):
    path = _write(
        tmp_path / "recipe.yml",
        "name: t\nproduct: p\nversion: '{{ BUILD_ENV_VERSION }}'\n"
        "inputs: {datasets: []}\n"
        "exports: {datasets: [{name: a, format: csv, filename: v{{ version | upper }}.csv}]}\n"
        "config: {a: {type: bool, default: true, description: A}}\n",
    )
    assert set(plan.declared_config(path) or {}) == {"a"}


def test_request_config_is_custom(tmp_path):
    from dcpy.lifecycle.launch import BuildRequest

    (tmp_path / "p").mkdir()
    _write(tmp_path / "p" / "recipe.yml", _recipe(config=DECLARATIONS))

    def custom(config) -> bool:
        return plan.request_config_is_custom(
            BuildRequest(
                product="p", version=None, recipe_file="recipe", config=config
            ),
            tmp_path,
        )

    assert not custom({})
    assert not custom({"fix_thing": False, "mode": "fast"})
    assert custom({"buffer_ft": 3})
    with pytest.raises(recipe_config.ConfigError):
        custom({"nope": 1})
    # Without the recipe to compare against, any config counts.
    assert plan.request_config_is_custom(
        BuildRequest(
            product="missing", version=None, recipe_file="recipe", config={"a": 1}
        ),
        tmp_path,
    )

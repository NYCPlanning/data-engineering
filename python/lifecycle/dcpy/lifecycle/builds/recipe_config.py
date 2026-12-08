"""Build config: typed flags a recipe declares in its `config:` section, and a build overrides.

    config:
      fix_boe_lgc_pointer:
        type: bool
        default: false
        description: Repoint BOE LGCs at the segment they belong to

Planning resolves each declared key to its default or the build's override (`resolve`), and
writes the result to the lock file as `resolved_config`, so it lands in build_metadata.json too.
The build's commands get it as `DBT_VARS`, JSON (`env`): products pass `dbt run --vars "$DBT_VARS"`.

A product with a dbt project keeps its `vars:` defaults in dbt_project.yml, so a plain `dbt run`
still works. `check_dbt_vars` fails planning when a declared key's default drifts from dbt's.
"""

import json
from collections.abc import Mapping
from pathlib import Path
from typing import Any

import yaml

from dcpy.lifecycle.builds.models import (
    ConfigDeclaration,
    ConfigType,
    ConfigValue,
    Recipe,
)

DBT_VARS_ENV = "DBT_VARS"
DBT_PROJECT_FILE = "dbt_project.yml"


class ConfigError(ValueError):
    pass


def validate_overrides(
    declarations: Mapping[str, ConfigDeclaration], overrides: Mapping[str, Any]
) -> None:
    """Raise ConfigError for an override of an undeclared key or of the wrong type."""
    errors = []
    for key, value in overrides.items():
        declaration = declarations.get(key)
        if declaration is None:
            errors.append(f"'{key}' isn't declared in the recipe's config")
        elif not declaration.allows(value):
            expected = (
                f"one of {declaration.options}"
                if declaration.type == ConfigType.choice
                else f"a {declaration.type}"
            )
            errors.append(f"'{key}' must be {expected}, not {value!r}")
    if errors:
        declared = ", ".join(sorted(declarations)) or "none"
        raise ConfigError(
            f"Invalid build config: {'; '.join(errors)}. Declared keys: {declared}"
        )


def resolve(
    declarations: Mapping[str, ConfigDeclaration],
    overrides: Mapping[str, Any] | None = None,
) -> dict[str, ConfigValue]:
    """Every declared key's value: its default, or the override. Overrides are validated."""
    overrides = coerce(declarations, overrides or {})
    return {
        key: overrides.get(key, declaration.default)
        for key, declaration in declarations.items()
    }


def coerce(
    declarations: Mapping[str, ConfigDeclaration], overrides: Mapping[str, Any]
) -> dict[str, ConfigValue]:
    """Overrides, validated, each as its key's declared type."""
    validate_overrides(declarations, overrides)
    return {key: declarations[key].coerce(value) for key, value in overrides.items()}


def non_defaults(
    declarations: Mapping[str, ConfigDeclaration], values: Mapping[str, Any]
) -> dict[str, Any]:
    """The values that differ from their declared default (an undeclared key counts)."""
    return {
        key: value
        for key, value in values.items()
        if key not in declarations or not _same(value, declarations[key].default)
    }


def parse_value(declaration: ConfigDeclaration, raw: str) -> ConfigValue:
    """A value given as text (e.g. on the command line), as the declaration's type."""

    def as_bool(text: str) -> bool:
        lowered = text.strip().lower()
        if lowered in {"true", "1", "yes"}:
            return True
        if lowered in {"false", "0", "no"}:
            return False
        raise ConfigError(f"{text!r} isn't a bool (true/false)")

    def as_int(text: str) -> int:
        try:
            return int(text)
        except ValueError:
            raise ConfigError(f"{text!r} isn't an int") from None

    def as_float(text: str) -> float:
        try:
            return float(text)
        except ValueError:
            raise ConfigError(f"{text!r} isn't a float") from None

    match declaration.type:
        case ConfigType.bool:
            return as_bool(raw)
        case ConfigType.int:
            return as_int(raw)
        case ConfigType.float:
            return as_float(raw)
        case ConfigType.str:
            return raw
        case ConfigType.choice:
            for option in declaration.options or []:
                text = str(option).lower() if isinstance(option, bool) else str(option)
                if text == (raw.lower() if isinstance(option, bool) else raw):
                    return option
            raise ConfigError(f"{raw!r} isn't one of {declaration.options}")


def parse_overrides(
    declarations: Mapping[str, ConfigDeclaration], pairs: list[str]
) -> dict[str, ConfigValue]:
    """`key=value` pairs, each value parsed as its key's declared type."""
    overrides: dict[str, ConfigValue] = {}
    for pair in pairs:
        key, sep, raw = pair.partition("=")
        key = key.strip()
        if not sep or not key:
            raise ConfigError(f"Expected key=value, got {pair!r}")
        if key not in declarations:
            validate_overrides(declarations, {key: raw})
        try:
            overrides[key] = parse_value(declarations[key], raw)
        except ConfigError as e:
            raise ConfigError(f"'{key}': {e}") from None
    return overrides


def custom(recipe: Recipe) -> dict[str, ConfigValue]:
    """A planned recipe's config values that differ from their defaults."""
    return non_defaults(recipe.config, recipe.resolved_config or {})


def env(recipe: Recipe) -> dict[str, str]:
    """`DBT_VARS` for a planned recipe's commands, when it declares config."""
    if recipe.resolved_config is None:
        return {}
    return {DBT_VARS_ENV: json.dumps(recipe.resolved_config, sort_keys=True)}


def _same(a: Any, b: Any) -> bool:
    return type(a) is type(b) and a == b


def dbt_vars(product_path: Path) -> dict[str, Any] | None:
    """The `vars:` of the product's dbt_project.yml; None without a dbt project."""
    project = product_path / DBT_PROJECT_FILE
    if not project.exists():
        return None
    return (yaml.safe_load(project.read_text(encoding="utf-8")) or {}).get("vars") or {}


def check_dbt_vars(
    declarations: Mapping[str, ConfigDeclaration], dbt_project_vars: Mapping[str, Any]
) -> None:
    """Raise ConfigError where a declared key's default differs from its dbt_project.yml var,
    in type or value. dbt vars the recipe doesn't declare are dbt's own business."""
    errors = [
        f"'{key}' defaults to {declaration.default!r} in the recipe but "
        f"{dbt_project_vars[key]!r} in {DBT_PROJECT_FILE}"
        for key, declaration in declarations.items()
        if key in dbt_project_vars
        and not _same(declaration.default, dbt_project_vars[key])
    ]
    if errors:
        raise ConfigError(
            f"Recipe config and {DBT_PROJECT_FILE} vars disagree: " + "; ".join(errors)
        )

"""Which engine (dcpy.utils.engines.Engine) a build's tables are in: the one place that
reads it off the recipe.

A build's inputs land where their ``destination`` says. A recipe whose inputs all load
into DuckDB is a DuckDB build, read from its DuckDB file; every other recipe (including
mixed postgres + duckdb, which exports don't support) reads from Postgres, the
long-standing default.
"""

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING

from dcpy.lifecycle.builds import metadata
from dcpy.lifecycle.builds.config import get_duckdb_path, uses_stage_dirs
from dcpy.lifecycle.builds.models import InputDatasetDestination
from dcpy.utils import duckdb as duckdb_utils
from dcpy.utils import postgres
from dcpy.utils.engines import Engine

if TYPE_CHECKING:
    from dcpy.lifecycle.builds.plan import Recipe


def _destinations(recipe: Recipe) -> set[InputDatasetDestination | None]:
    return {ds.destination for ds in recipe.inputs.datasets}


def has_duckdb(recipe: Recipe) -> bool:
    """Whether the build has a DuckDB file: some input loads into DuckDB (and the recipe
    has a version, which the file's path needs)."""
    return InputDatasetDestination.duckdb in _destinations(recipe) and bool(
        recipe.version
    )


def is_duckdb(recipe: Recipe) -> bool:
    """Whether the build's engine is DuckDB: every input that loads, loads into DuckDB."""
    destinations = _destinations(recipe)
    return (
        InputDatasetDestination.duckdb in destinations
        and InputDatasetDestination.postgres not in destinations
    )


def duckdb_path(recipe: Recipe) -> Path:
    """The build's DuckDB file."""
    if not recipe.version:
        raise ValueError("Recipe version must be set to find its DuckDB file")
    return get_duckdb_path(
        recipe.product, recipe.version, recipe.duckdb_filename, uses_stage_dirs(recipe)
    )


def duckdb_client(recipe: Recipe) -> duckdb_utils.DuckDBClient:
    """A client on the build's DuckDB file, in the build's schema."""
    return duckdb_utils.DuckDBClient(
        db_path=duckdb_path(recipe), schema=metadata.build_name()
    )


def postgres_client() -> postgres.PostgresClient:
    """A client on the build's Postgres schema."""
    return postgres.PostgresClient(schema=metadata.build_name())


def for_recipe(recipe: Recipe) -> Engine:
    """The build's engine."""
    return duckdb_client(recipe) if is_duckdb(recipe) else postgres_client()

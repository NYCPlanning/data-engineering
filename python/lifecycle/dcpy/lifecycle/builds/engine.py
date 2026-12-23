"""The build's engine (dcpy.utils.engines.Engine): the database its tables are in.

Engines are registered by name, as connectors are: a house package's setup (DCP's:
dcpy.gde.setup()) calls `register_engine` with a factory, and lifecycle looks the build's
engine up by name, passing only the build's own bits (its schema and its database file).
Lifecycle knows the Engine protocol and engine names, never a concrete client.

The name comes from the recipe: its inputs land where their ``destination`` says. A recipe
whose inputs all load into DuckDB uses ``duckdb``; every other recipe (including mixed
postgres + duckdb, which exports don't support) uses ``postgres``, the long-standing
default.
"""

from __future__ import annotations

import threading
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Protocol

from dcpy.lifecycle import setup
from dcpy.lifecycle.builds import metadata
from dcpy.lifecycle.builds.config import get_duckdb_path, uses_stage_dirs
from dcpy.lifecycle.builds.models import InputDatasetDestination
from dcpy.utils.engines import Engine

if TYPE_CHECKING:
    from dcpy.lifecycle.builds.plan import Recipe

POSTGRES = InputDatasetDestination.postgres.value
DUCKDB = InputDatasetDestination.duckdb.value


class EngineFactory(Protocol):
    def __call__(self, *, schema: str, path: Path | None) -> Engine:
        """An engine on the build's ``schema``. ``path`` is the build's database file,
        for an engine that keeps one (DuckDB; None for the others). Called on each lookup,
        so it should be cheap."""
        ...


@dataclass(frozen=True)
class Registration:
    name: str
    factory: EngineFactory
    origin: str | None = None


class EngineError(Exception):
    pass


_engines: dict[str, Registration] = {}
_lock = threading.Lock()


def register_engine(
    name: str, factory: EngineFactory, *, origin: str | None = None
) -> None:
    """Register ``factory`` as engine ``name``, replacing anything registered under it."""
    with _lock:
        _engines[name] = Registration(name, factory, origin)


def unregister_engine(name: str) -> None:
    with _lock:
        _engines.pop(name, None)


def registered() -> list[Registration]:
    """The registered engines, in registration order."""
    setup.ensure()
    return list(_engines.values())


def get(name: str, *, schema: str, path: Path | None = None) -> Engine:
    """Engine ``name`` on ``schema`` (and ``path``, its database file if it keeps one)."""
    setup.ensure()
    registration = _engines.get(name)
    if registration is None:
        raise EngineError(
            f"No build engine named {name!r} is registered "
            f"(registered: {sorted(_engines)}). {setup.HINT}"
        )
    return registration.factory(schema=schema, path=path)


# --- a product's build database


class BuildDatabases(Protocol):
    """Which database a product builds in, on the Postgres engine (BUILD_ENGINE_DB). A house
    package registers one (DCP's: dcpy.gde.postgres_schemas); without one, builds use the
    environment's BUILD_ENGINE_DB."""

    def database(self, product: str) -> str | None:
        """The build database of `product` (its folder under products/); None for a product
        that doesn't build on Postgres. Raises a ValueError when it should have one."""
        ...

    def check_recipe(self, recipe: Recipe, database: str | None) -> None:
        """Raises a ValueError when the recipe sets BUILD_ENGINE_DB itself, to anything but
        `database`."""
        ...


_build_databases: list[BuildDatabases] = []


def register_build_databases(databases: BuildDatabases) -> None:
    """Register what decides products' build databases, replacing what was registered."""
    with _lock:
        _build_databases[:] = [databases]


def unregister_build_databases() -> None:
    with _lock:
        _build_databases.clear()


def build_databases() -> BuildDatabases | None:
    """What decides products' build databases, or None when nothing was registered."""
    setup.ensure()
    return _build_databases[0] if _build_databases else None


# --- the recipe's engine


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


def engine_name(recipe: Recipe) -> str:
    """The name of the build's engine."""
    return DUCKDB if is_duckdb(recipe) else POSTGRES


def duckdb_path(recipe: Recipe) -> Path:
    """The build's DuckDB file."""
    if not recipe.version:
        raise ValueError("Recipe version must be set to find its DuckDB file")
    return get_duckdb_path(
        recipe.product, recipe.version, recipe.duckdb_filename, uses_stage_dirs(recipe)
    )


def for_recipe(recipe: Recipe, schema: str | None = None) -> Engine:
    """The build's engine, on its schema (default: the build's name)."""
    name = engine_name(recipe)
    path = duckdb_path(recipe) if name == DUCKDB else None
    return get(name, schema=schema or metadata.build_name(), path=path)

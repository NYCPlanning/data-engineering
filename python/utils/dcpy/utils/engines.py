"""The build engine: the database a build's tables live in, as the code reading them out
needs it.

``Engine`` is a protocol. ``postgres.PostgresClient`` and ``duckdb.DuckDBClient`` both
implement it, so code that writes a build's tables somewhere (e.g.
``dcpy.lifecycle.builds.tables``) takes an ``Engine`` and never asks which one it has.
Which engine a build uses, and how it's built, is configured above this package: lifecycle
keeps a registry of engine factories by name (``dcpy.lifecycle.builds.engine``).

Names passed in are bare table names in the client's schema; ``relation`` qualifies one
for SQL. Queries are plain SELECTs in the engine's dialect, built from ``relation`` and
``cast_double``.
"""

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING, Protocol, runtime_checkable

if TYPE_CHECKING:
    import geopandas as gpd


@runtime_checkable
class Engine(Protocol):
    schema: str

    def relation(self, name: str, /) -> str:
        """``name`` qualified by the client's schema, quoted as the engine needs, for SQL."""
        ...

    def table_exists(self, name: str, /) -> bool:
        """Whether a table or view ``name`` is in the client's schema."""
        ...

    def geometry_columns(self, table: str, /) -> list[str]:
        """The geometry columns of ``table``, sorted."""
        ...

    def read_geodataframe(
        self, query: str, geom_column: str, crs: str | None = None
    ) -> gpd.GeoDataFrame:
        """A SELECT's rows as a GeoDataFrame on ``geom_column``. Its CRS is the
        geometry's own, else ``crs``."""
        ...

    def query_to_parquet(self, query: str, path: Path, /) -> None:
        """Write a SELECT's rows to a Parquet file (no geometry handling)."""
        ...

    def cast_double(self, expr: str, /) -> str:
        """SQL casting ``expr`` to an 8-byte float."""
        ...

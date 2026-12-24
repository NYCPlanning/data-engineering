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

How data gets *into* an engine stays engine-specific (each has its own bulk loaders, e.g.
pg_dump and ogr2ogr for Postgres, ST_Read for DuckDB); lifecycle picks a loader by the
engine's name (dcpy.lifecycle.data_loader).
"""

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING, Protocol, runtime_checkable

if TYPE_CHECKING:
    import geopandas as gpd
    import pandas as pd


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

    def query_to_typed_parquet(
        self,
        query: str,
        path: Path,
        /,
        *,
        geom_column: str | None = None,
        crs: str | None = None,
    ) -> int:
        """Stream a SELECT's rows to (Geo)Parquet, each column with the type the engine
        declares for it (sizes and widths included), geometry as WKB on ``geom_column``.
        Returns the row count."""
        ...

    def cast_double(self, expr: str, /) -> str:
        """SQL casting ``expr`` to an 8-byte float."""
        ...

    def execute_query(self, query: str, /) -> None:
        """Run a statement that returns nothing (DDL, INSERT, ...)."""
        ...

    def query_to_df(self, query: str, /) -> pd.DataFrame:
        """A SELECT's rows as a DataFrame."""
        ...

    def clear_schema(self) -> None:
        """Drop the client's schema and everything in it, and create it empty."""
        ...

    def read_table_df(self, table_name: str, /) -> pd.DataFrame:
        """A table's rows as a DataFrame."""
        ...

    def read_table_gdf(
        self, table_name: str, /, geom_column: str = "geom"
    ) -> gpd.GeoDataFrame:
        """A table's rows as a GeoDataFrame on ``geom_column``."""
        ...

    def get_integer_column_dtypes(self, table_name: str, /) -> dict[str, str]:
        """Pandas nullable integer dtype for each whole-number column of a table."""
        ...

    def export_to_csv(
        self,
        table_name: str,
        output_path: Path,
        /,
        *,
        query: str | None = None,
        include_header: bool = True,
    ) -> None:
        """Write a table (or ``query``'s rows instead) to a CSV file."""
        ...

    def export_to_parquet(
        self, table_name: str, output_path: Path, /, *, query: str | None = None
    ) -> None:
        """Write a table (or ``query``'s rows instead) to a Parquet file. Geometry is
        written as the engine has it: hex WKB from Postgres, GEOMETRY from DuckDB."""
        ...

    def create_table_from_csv(self, file_path: Path, /) -> None:
        """Replace table ``<file name stem>`` with a CSV file's rows."""
        ...

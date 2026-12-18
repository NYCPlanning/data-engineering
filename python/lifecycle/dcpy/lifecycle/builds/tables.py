"""A recipe's `exports.tables`: build tables written to the build's parquet/ folder, the
package stage's inputs (dcpy.lifecycle.builds.packaging).

Each table is one file, ``parquet/<name>.parquet``: GeoParquet when it has a geometry
column, else Parquet. ``name`` is the entry's ``as``, or the table's own name. A table with
curved geometry, loaded with ``load_engine: curves`` as a linear table plus its arcs in
``<table>_arcs`` (dcpy.geospatial.curves), also writes ``parquet/<name>.arcs.parquet``
(columns x0, y0, x1, y1, x2, y2), named to sort beside its linear file. Packaging
re-curves the linear file from its arcs for formats that hold curves (FGDB) and writes
it as it is for every other.

Works for Postgres and DuckDB builds. Spatial tables go through a GeoDataFrame, as the
existing exports do; plain tables stream from DuckDB.
"""

from __future__ import annotations

import shutil
from pathlib import Path

from dcpy.geospatial.curves.match import ARC_COLUMNS
from dcpy.lifecycle.builds.models import BuildExports, ExportTable
from dcpy.utils import datastores, postgres
from dcpy.utils import duckdb as duckdb_utils
from dcpy.utils.logging import logger

# The build output's folder of exported tables
PARQUET_DIR = "parquet"
ARCS_SUFFIX = ".arcs.parquet"

Client = postgres.PostgresClient | duckdb_utils.DuckDBClient


def parquet_path(folder: Path, name: str) -> Path:
    """A table's file in a build output folder."""
    return folder / PARQUET_DIR / f"{name}.parquet"


def arcs_path(folder: Path, name: str) -> Path:
    """A curved table's arcs, beside its (linear) file."""
    return folder / PARQUET_DIR / f"{name}{ARCS_SUFFIX}"


def _relation(client: Client, name: str) -> str:
    if isinstance(client, duckdb_utils.DuckDBClient):
        return f"{client.schema}.{duckdb_utils.sanitize_name(name)}"
    return f'"{client.schema}"."{name}"'


def _select(client: Client, table: ExportTable) -> str:
    query = f"SELECT * FROM {_relation(client, table.table)}"
    if table.order_by:
        query += f" ORDER BY {table.order_by}"
    return query


def _exists(client: Client, name: str) -> bool:
    if isinstance(client, duckdb_utils.DuckDBClient):
        return client.table_exists(name)
    return name in client.get_schema_tables()


def _geometry_columns(client: Client, table: str) -> list[str]:
    if isinstance(client, duckdb_utils.DuckDBClient):
        rows = client.conn.execute(
            f"SELECT column_name FROM (DESCRIBE SELECT * FROM {_relation(client, table)}) "
            "WHERE column_type LIKE 'GEOMETRY%'"
        ).fetchall()
        return [r[0] for r in rows]
    return sorted(client.get_geometry_columns(table))


def _geom_column(client: Client, table: ExportTable) -> str | None:
    if table.geom_column:
        return table.geom_column
    columns = _geometry_columns(client, table.table)
    if len(columns) > 1:
        raise ValueError(
            f"{table.table} has geometry columns {columns}: set its geom_column"
        )
    return columns[0] if columns else None


def _read_gdf(client: Client, query: str, geom_column: str, crs: str | None):
    import geopandas as gpd
    import pandas as pd
    import shapely

    if isinstance(client, postgres.PostgresClient):
        from sqlalchemy import text

        with client.engine.connect() as conn:
            gdf = gpd.read_postgis(text(query), conn, geom_col=geom_column)
        if gdf.crs is None and crs:
            gdf = gdf.set_crs(crs)
        return gdf
    row = client.conn.execute(
        f"SELECT ST_CRS({geom_column}) FROM ({query}) "
        f"WHERE {geom_column} IS NOT NULL LIMIT 1"
    ).fetchone()
    df = client.conn.execute(
        f"SELECT * EXCLUDE ({geom_column}), ST_AsWKB({geom_column}) AS {geom_column} "
        f"FROM ({query})"
    ).df()
    df[geom_column] = shapely.from_wkb(
        [bytes(w) if pd.notna(w) else None for w in df[geom_column]]
    )
    return gpd.GeoDataFrame(
        df, geometry=geom_column, crs=(row[0] if row and row[0] else None) or crs
    )


_MULTI = {
    "Point": "MultiPoint",
    "LineString": "MultiLineString",
    "Polygon": "MultiPolygon",
}


def _promote_to_multi(gdf):
    """Within a geometry family, one type: Polygon + MultiPolygon becomes MultiPolygon
    (and so on), as a shapefile or FGDB layer needs. Families stay mixed (e.g. points
    and polygons): GeoParquet holds them, and a recipe splits them with geometry_type
    for formats that can't."""
    import geopandas as gpd
    import shapely

    types = set(gdf.geom_type.dropna())
    for single, multi in _MULTI.items():
        if {single, multi} <= types:
            to_multi = getattr(shapely, multi)
            gdf = gdf.copy()
            gdf[gdf.geometry.name] = gpd.GeoSeries(
                [
                    to_multi([g]) if g is not None and g.geom_type == single else g
                    for g in gdf.geometry
                ],
                index=gdf.index,
                crs=gdf.crs,
            )
    return gdf


def export_table(
    table: ExportTable, folder: Path, client: Client, crs: str | None = None
) -> Path:
    """Write one table to ``parquet/<name>.parquet`` under ``folder``, plus its arcs when
    it has them. ``crs`` is stamped on geometry that carries none."""
    path = parquet_path(folder, table.name)
    path.parent.mkdir(parents=True, exist_ok=True)
    query = _select(client, table)
    geom = _geom_column(client, table)
    logger.info(f"Exporting table {table.table} to {path.name}")
    if geom is None:
        if table.geometry_type:
            raise ValueError(f"{table.table} has no geometry to filter by type")
        if isinstance(client, duckdb_utils.DuckDBClient):
            client.export_to_parquet(table.table, path, query=query)
        else:
            client.execute_select_query(query).to_parquet(path, index=False)
    else:
        gdf = _read_gdf(client, query, geom, crs)
        gdf = datastores.filter_geometry_type(gdf, table.geometry_type, table.name)
        _promote_to_multi(gdf).to_parquet(path, index=False)

    arcs = table.arcs
    if arcs is None and _exists(client, f"{table.table}_arcs"):
        arcs = f"{table.table}_arcs"
    if arcs:
        export_arcs(arcs, arcs_path(folder, table.name), client)
    return path


def export_arcs(relations: str | list[str], path: Path, client: Client) -> None:
    """Write the arcs (x0, y0, x1, y1, x2, y2: start, interior and end control points)
    of one or more relations to ``path``."""
    relations = [relations] if isinstance(relations, str) else relations
    if isinstance(client, duckdb_utils.DuckDBClient):
        columns = ", ".join(f"{c}::DOUBLE AS {c}" for c in ARC_COLUMNS)
    else:
        columns = ", ".join(f"{c}::double precision AS {c}" for c in ARC_COLUMNS)
    query = " UNION ALL ".join(
        f"SELECT {columns} FROM {_relation(client, r)}" for r in relations
    )
    logger.info(f"Exporting arcs of {relations} to {path.name}")
    if isinstance(client, duckdb_utils.DuckDBClient):
        client.export_to_parquet(path.stem, path, query=query)
    else:
        client.execute_select_query(query).to_parquet(path, index=False)


def export_tables(exports: BuildExports, folder: Path, client: Client) -> list[Path]:
    """Write every `exports.tables` entry to ``folder``'s parquet/ folder (replacing it)."""
    if not exports.tables:
        return []
    target = folder / PARQUET_DIR
    if target.exists():
        shutil.rmtree(target)
    target.mkdir(parents=True)
    return [export_table(t, folder, client, exports.crs) for t in exports.tables]

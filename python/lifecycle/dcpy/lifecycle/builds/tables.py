"""A recipe's `exports.tables`: build tables written to the build's parquet/ folder, the
package stage's inputs (dcpy.lifecycle.builds.packaging).

Each table is one file, ``parquet/<name>.parquet``: GeoParquet when it has a geometry
column, else Parquet. ``name`` is the entry's ``as``, or the table's own name. A table with
curved geometry, loaded with ``load_engine: curves`` as a linear table plus its arcs in
``<table>_arcs`` (dcpy.geospatial.curves), also writes ``parquet/<name>.arcs.parquet``
(columns x0, y0, x1, y1, x2, y2), named to sort beside its linear file. Packaging
re-curves the linear file from its arcs for formats that hold curves (FGDB) and writes
it as it is for every other.

Reads from the build's engine (dcpy.utils.engines.Engine; which one is
dcpy.lifecycle.builds.engine's call). Spatial tables go through a GeoDataFrame, as the
existing exports do; plain tables and arcs go straight to Parquet (streamed where the
engine can).
"""

from __future__ import annotations

import shutil
from pathlib import Path

from dcpy.geospatial.curves.match import ARC_COLUMNS
from dcpy.lifecycle.builds.models import BuildExports, ExportTable
from dcpy.utils import datastores
from dcpy.utils.engines import Engine
from dcpy.utils.logging import logger

# The build output's folder of exported tables
PARQUET_DIR = "parquet"
ARCS_SUFFIX = ".arcs.parquet"


def parquet_path(folder: Path, name: str) -> Path:
    """A table's file in a build output folder."""
    return folder / PARQUET_DIR / f"{name}.parquet"


def arcs_path(folder: Path, name: str) -> Path:
    """A curved table's arcs, beside its (linear) file."""
    return folder / PARQUET_DIR / f"{name}{ARCS_SUFFIX}"


def _select(engine: Engine, table: ExportTable) -> str:
    columns = ", ".join(table.columns) if table.columns else "*"
    query = f"SELECT {columns} FROM {engine.relation(table.table)}"
    if table.where:
        query += f" WHERE {table.where}"
    if table.order_by:
        query += f" ORDER BY {table.order_by}"
    return query


def _geom_column(engine: Engine, table: ExportTable) -> str | None:
    if table.geom_column:
        return table.geom_column
    if table.columns:
        return None  # a select list has the geometry only when geom_column names it
    columns = engine.geometry_columns(table.table)
    if len(columns) > 1:
        raise ValueError(
            f"{table.table} has geometry columns {columns}: set its geom_column"
        )
    return columns[0] if columns else None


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
    table: ExportTable, folder: Path, engine: Engine, crs: str | None = None
) -> Path:
    """Write one table to ``parquet/<name>.parquet`` under ``folder``, plus its arcs when
    it has them. ``crs`` is stamped on geometry that carries none."""
    path = parquet_path(folder, table.name)
    path.parent.mkdir(parents=True, exist_ok=True)
    query = _select(engine, table)
    geom = _geom_column(engine, table)
    logger.info(f"Exporting table {table.table} to {path.name}")
    if table.keep_types:
        engine.query_to_typed_parquet(query, path, geom_column=geom, crs=crs)
    elif geom is None:
        if table.geometry_type:
            raise ValueError(f"{table.table} has no geometry to filter by type")
        engine.query_to_parquet(query, path)
    else:
        gdf = engine.read_geodataframe(query, geom, crs)
        gdf = datastores.filter_geometry_type(gdf, table.geometry_type, table.name)
        _promote_to_multi(gdf).to_parquet(path, index=False)

    arcs = table.arcs
    if arcs is None and engine.table_exists(f"{table.table}_arcs"):
        arcs = f"{table.table}_arcs"
    if arcs:
        export_arcs(arcs, arcs_path(folder, table.name), engine)
    return path


def export_arcs(relations: str | list[str], path: Path, engine: Engine) -> None:
    """Write the arcs (x0, y0, x1, y1, x2, y2: start, interior and end control points)
    of one or more relations to ``path``."""
    relations = [relations] if isinstance(relations, str) else relations
    columns = ", ".join(f"{engine.cast_double(c)} AS {c}" for c in ARC_COLUMNS)
    query = " UNION ALL ".join(
        f"SELECT {columns} FROM {engine.relation(r)}" for r in relations
    )
    logger.info(f"Exporting arcs of {relations} to {path.name}")
    engine.query_to_parquet(query, path)


def export_tables(exports: BuildExports, folder: Path, engine: Engine) -> list[Path]:
    """Write every `exports.tables` entry to ``folder``'s parquet/ folder (replacing it)."""
    if not exports.tables:
        return []
    target = folder / PARQUET_DIR
    if target.exists():
        shutil.rmtree(target)
    target.mkdir(parents=True)
    return [export_table(t, folder, engine, exports.crs) for t in exports.tables]

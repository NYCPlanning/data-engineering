"""Fold (Geo)Parquet layers into a File Geodatabase.

Parquet is the build's output format; an FGDB is packaged from it. Each layer is one
parquet file. Its geometry column and CRS come from the file's GeoParquet metadata, and
geometry is written as WKB as-is, so curved (ISO curve) WKB from ``recurve_parquet``
keeps its curves. A file without GeoParquet metadata is written as an attribute table.
"""

from __future__ import annotations

import json
import tempfile
from dataclasses import dataclass, field
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
from pyogrio.raw import write_arrow
from pyproj import CRS

from dcpy.geospatial.gdb.fgdb import zip_gdb


@dataclass
class ParquetLayer:
    name: str
    path: Path
    # GDAL geometry type for the layer, e.g. "MultiPolygon". Defaults to the Multi* type
    # in the GeoParquet metadata. FGDB has no separate curved types: a MultiPolygon
    # layer holds MultiSurface features too.
    geometry_type: str | None = None
    # e.g. the source GDB's xy grid (curves.read.gdb_xy_grid), so coordinates
    # round-trip exactly
    layer_options: dict[str, str] = field(default_factory=dict)
    # The CRS to write when the file declares none (e.g. "EPSG:2263")
    crs: str | None = None


def _crs_wkt(crs) -> str | None:
    """GeoParquet CRS: PROJJSON (a dict), or a string such as "EPSG:2263"."""
    if not crs:
        return None
    return (
        CRS.from_json_dict(crs) if isinstance(crs, dict) else CRS.from_user_input(crs)
    ).to_wkt()


def _geo_metadata(parquet: pq.ParquetFile) -> dict | None:
    raw = (parquet.metadata.metadata or {}).get(b"geo")
    return json.loads(raw) if raw else None


def _layer_type(geo: dict) -> str:
    col = geo["columns"][geo["primary_column"]]
    types = col.get("geometry_types") or []
    multi = [t for t in types if t.startswith("Multi")]
    return (multi or types or ["Unknown"])[0]


def layer_geometry_type(path: Path) -> str | None:
    """The FGDB layer type a GeoParquet file defaults to: the Multi* type in its
    metadata (None for an attribute table)."""
    geo = _geo_metadata(pq.ParquetFile(str(path)))
    return None if geo is None else _layer_type(geo)


def gdal_field(f: pa.Field, *, decimals_as_double: bool = False) -> pa.Field:
    """The field as GDAL is given it: only the metadata GDAL reads when it makes a field
    from Arrow (``GDAL:OGR:width`` and the rest, e.g. a varchar's width; see
    dcpy.utils.postgres_parquet). With ``decimals_as_double``, a decimal with decimal
    places becomes a double (see ``gdal_array``): an FGDB's Real is one either way, and a
    shapefile needs the decimal, whose places GDAL writes as the field's."""
    gdal: dict[bytes | str, bytes | str] = {
        k: v for k, v in (f.metadata or {}).items() if k.startswith(b"GDAL:OGR:")
    }
    if decimals_as_double and pa.types.is_decimal(f.type) and f.type.scale > 0:
        f = f.with_type(pa.float64())
    return f.remove_metadata().with_metadata(gdal) if gdal else f.remove_metadata()


def gdal_array(values: pa.Array, field: pa.Field) -> pa.Array:
    """``values`` cast to ``gdal_field``'s type. A decimal goes to double through its text:
    Arrow's and GDAL's own conversions are off by an ulp for many values (23.92 as
    23.919999999999998), where parsing the text, as ogr2ogr from Postgres does, isn't.
    (A shapefile's decimal is written as text with its places, so the ulp is rounded
    away there.)"""
    if pa.types.is_decimal(values.type) and pa.types.is_floating(field.type):
        values = values.cast(pa.string())
    return values.cast(field.type)


def write_parquet_layer(
    layer: ParquetLayer, gdb: Path, *, append: bool, batch_size: int = 10_000
) -> None:
    """Write one parquet file as a layer of ``gdb`` (created unless ``append``)."""
    parquet = pq.ParquetFile(str(layer.path))
    geo = _geo_metadata(parquet)
    # An all-null column has Arrow's null type, which GDAL can't make a field from;
    # write it as a string field (what the old GeoDataFrame writer did).
    schema = pa.schema(
        pa.field(f.name, pa.string())
        if pa.types.is_null(f.type)
        else gdal_field(f, decimals_as_double=True)
        for f in parquet.schema_arrow
    )
    kwargs: dict = {}
    if geo is not None:
        geom_col = geo["primary_column"]
        geometry_type = layer.geometry_type or _layer_type(geo)
        crs = geo["columns"][geom_col].get("crs") or layer.crs
        kwargs = {
            "geometry_name": geom_col,
            "geometry_type": geometry_type,
            "crs": _crs_wkt(crs),
        }
        schema = pa.schema(
            pa.field(f.name, pa.binary()) if f.name == geom_col else f for f in schema
        )
    batches = (
        pa.RecordBatch.from_arrays(
            [gdal_array(b.column(f.name), f) for f in schema], schema=schema
        )
        if b.schema != schema
        else b
        for b in parquet.iter_batches(batch_size)
    )
    write_arrow(
        pa.RecordBatchReader.from_batches(schema, batches),
        str(gdb),
        layer=layer.name,
        driver="OpenFileGDB",
        append=append,
        layer_options=layer.layer_options or None,
        **kwargs,
    )


def write_gdb_from_parquet(layers: list[ParquetLayer], gdb_zip: Path) -> Path:
    """Write ``layers`` (in order) to one FGDB, zipped at ``gdb_zip``.

    The archive's top-level entry is ``<name>.gdb``, where ``name`` is ``gdb_zip``'s
    name without ``.zip`` (and without a second ``.gdb``).
    """
    stem = gdb_zip.name.removesuffix(".zip").removesuffix(".gdb")
    with tempfile.TemporaryDirectory() as tmp:
        gdb = Path(tmp) / f"{stem}.gdb"
        for i, layer in enumerate(layers):
            write_parquet_layer(layer, gdb, append=i > 0)
        gdb_zip.parent.mkdir(parents=True, exist_ok=True)
        gdb_zip.unlink(missing_ok=True)
        zip_gdb(gdb, gdb_zip)
    return gdb_zip


__all__ = [
    "ParquetLayer",
    "gdal_array",
    "gdal_field",
    "layer_geometry_type",
    "write_gdb_from_parquet",
    "write_parquet_layer",
]

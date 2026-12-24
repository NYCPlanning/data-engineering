"""Stream a Postgres query to (Geo)Parquet, keeping each column's declared type.

Arrow types follow the column's Postgres type: smallint/integer/bigint as int16/32/64,
numeric(p, s) as decimal128(p, s), real/double as float32/64, text and varchar as strings,
boolean, date and timestamp as themselves; anything else as its text. What Arrow can't hold
goes in field metadata under GDAL's keys, which GDAL reads when it writes a field from
Arrow (a shapefile or FGDB, dcpy.geospatial): a varchar(n) or char(n) field's width n
(``GDAL:OGR:width``), and numeric(p, 0)'s p. A table's NOT NULL column is a non-nullable
field. A numeric without a declared precision is float64.

Rows are fetched through a server-side cursor, a batch at a time, so the query's result is
never all in memory. Geometry goes out as WKB, with GeoParquet metadata (its types, and its
CRS: the geometry's SRID, else ``crs``); Polygon and MultiPolygon in one column (and so on)
come out all Multi.
"""

from __future__ import annotations

import json
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

WIDTH = b"GDAL:OGR:width"

_INTEGERS = {"int2": pa.int16(), "int4": pa.int32(), "int8": pa.int64()}
_FLOATS = {"float4": pa.float32(), "float8": pa.float64()}
_TEXT = {"text", "varchar", "bpchar", "name", "citext"}
_MULTI = {
    "Point": "MultiPoint",
    "LineString": "MultiLineString",
    "Polygon": "MultiPolygon",
}


def _quote(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _field(name: str, typname: str, typmod: int, not_null: bool) -> pa.Field:
    metadata: dict[bytes | str, bytes | str] | None = None
    type_: pa.DataType
    if typname in _INTEGERS:
        type_ = _INTEGERS[typname]
    elif typname in _FLOATS:
        type_ = _FLOATS[typname]
    elif typname == "numeric" and typmod >= 4:
        precision, scale = ((typmod - 4) >> 16) & 0xFFFF, (typmod - 4) & 0xFFFF
        type_ = pa.decimal128(precision, scale)
        if scale == 0:
            metadata = {WIDTH: str(precision).encode()}
    elif typname == "numeric":
        type_ = pa.float64()
    elif typname in _TEXT:
        type_ = pa.string()
        if typname in ("varchar", "bpchar") and typmod >= 4:
            metadata = {WIDTH: str(typmod - 4).encode()}
    elif typname == "bool":
        type_ = pa.bool_()
    elif typname == "date":
        type_ = pa.date32()
    elif typname == "timestamp":
        type_ = pa.timestamp("us")
    elif typname == "timestamptz":
        type_ = pa.timestamp("us", tz="UTC")
    else:
        type_ = pa.string()
    return pa.field(name, type_, nullable=not not_null, metadata=metadata)


def _describe(conn, query: str) -> list[tuple[str, str, int, bool]]:
    """(name, type name, type modifier, NOT NULL) of each column of the query's result.
    The modifier and NOT NULL come from the table a column is read from (-1 and False
    for a computed one)."""
    with conn.cursor() as cur:
        cur.execute(f"SELECT * FROM ({query}) q LIMIT 0")
        description = list(cur.description)
        oids = sorted({d.type_code for d in description})
        cur.execute("SELECT oid, typname FROM pg_type WHERE oid = ANY(%s)", (oids,))
        typnames = dict(cur.fetchall())
        sources = [(d.table_oid, d.table_column) for d in description if d.table_oid]
        attributes: dict[tuple[int, int], tuple[int, bool]] = {}
        if sources:
            cur.execute(
                "SELECT attrelid, attnum, atttypmod, attnotnull FROM pg_attribute "
                "WHERE (attrelid, attnum) IN (SELECT * FROM unnest(%s::oid[], %s::int2[]))",
                ([s[0] for s in sources], [s[1] for s in sources]),
            )
            attributes = {(r[0], r[1]): (r[2], r[3]) for r in cur.fetchall()}
    columns = []
    for d in description:
        typmod, not_null = attributes.get((d.table_oid, d.table_column), (-1, False))
        columns.append((d.name, typnames[d.type_code], typmod, not_null))
    return columns


def _geometry(conn, query: str, geom_column: str) -> tuple[list[str], int | None]:
    """The geometry column's types (GeoParquet names) and its one SRID (None for 0)."""
    with conn.cursor() as cur:
        cur.execute(
            f"SELECT DISTINCT substr(ST_GeometryType({_quote(geom_column)}), 4), "
            f"ST_SRID({_quote(geom_column)}) FROM ({query}) q "
            f"WHERE {_quote(geom_column)} IS NOT NULL"
        )
        rows = cur.fetchall()
    srids = {r[1] for r in rows}
    if len(srids) > 1:
        raise ValueError(f"Geometry column {geom_column} mixes SRIDs {sorted(srids)}")
    srid = srids.pop() if srids else None
    return sorted({r[0] for r in rows}), (srid or None)


def _crs(srid: int | None, crs: str | None):
    """GeoParquet's crs: PROJJSON when pyproj is there, else the CRS string."""
    given = f"EPSG:{srid}" if srid else crs
    if not given:
        return None
    try:
        from pyproj import CRS
    except ImportError:
        return given
    return CRS.from_user_input(given).to_json_dict()


def _array(values: list, field: pa.Field) -> pa.Array:
    if pa.types.is_string(field.type):
        values = [v if v is None or isinstance(v, str) else str(v) for v in values]
    return pa.array(values, type=field.type)


def write(
    conn,
    query: str,
    path: Path,
    *,
    geom_column: str | None = None,
    crs: str | None = None,
    batch_size: int = 10_000,
) -> int:
    """Write ``query``'s rows to ``path`` through psycopg2 connection ``conn``. Returns
    the row count."""
    autocommit = conn.autocommit
    conn.autocommit = False  # a server-side cursor lives in a transaction
    try:
        columns = _describe(conn, query)
        names = [c[0] for c in columns]
        if geom_column is not None and geom_column not in names:
            raise ValueError(f"No geometry column {geom_column} in {names}")
        fields = []
        select = []
        metadata: dict[bytes | str, bytes | str] | None = None
        for name, typname, typmod, not_null in columns:
            if name == geom_column:
                types, srid = _geometry(conn, query, geom_column)
                geometry = _quote(name)
                if any(_MULTI.get(t) in types for t in types):
                    geometry = f"ST_Multi({geometry})"
                    types = sorted({_MULTI.get(t, t) for t in types})
                select.append(f"ST_AsBinary({geometry}) AS {_quote(name)}")
                fields.append(pa.field(name, pa.binary(), nullable=not not_null))
                geo_column = {"encoding": "WKB", "geometry_types": types}
                if (projjson := _crs(srid, crs)) is not None:
                    geo_column["crs"] = projjson
                metadata = {
                    b"geo": json.dumps(
                        {
                            "version": "1.0.0",
                            "primary_column": name,
                            "columns": {name: geo_column},
                        }
                    ).encode()
                }
            else:
                select.append(_quote(name))
                fields.append(_field(name, typname, typmod, not_null))
        schema = pa.schema(fields, metadata=metadata)

        rows_written = 0
        path.parent.mkdir(parents=True, exist_ok=True)
        with (
            conn.cursor(name="dcpy_typed_parquet") as cur,
            pq.ParquetWriter(str(path), schema) as writer,
        ):
            cur.itersize = batch_size
            cur.execute(f"SELECT {', '.join(select)} FROM ({query}) q")
            while rows := cur.fetchmany(batch_size):
                by_column = list(zip(*rows))
                arrays = []
                for f, column in zip(fields, by_column):
                    values = list(column)
                    if pa.types.is_binary(f.type):
                        values = [None if v is None else bytes(v) for v in values]
                    arrays.append(_array(values, f))
                writer.write_batch(pa.RecordBatch.from_arrays(arrays, schema=schema))
                rows_written += len(rows)
        return rows_written
    finally:
        conn.rollback()
        conn.autocommit = autocommit

"""query_to_typed_parquet: a Postgres query streamed to GeoParquet with its declared types."""

import json
from decimal import Decimal

import pyarrow as pa
import pyarrow.parquet as pq
import shapely


def test_query_to_typed_parquet(clean_build_engine, tmp_path):
    pg = clean_build_engine
    pg.create_schema()
    table = f'"{pg.schema}".lots'
    pg.execute_query(
        f"""
        CREATE TABLE {table} (
            borough varchar(2) NOT NULL, block int4, lot int2, zipcode numeric(10, 0),
            numfloors numeric(19, 7), notes text, geom geometry(Geometry, 2263)
        );
        INSERT INTO {table} VALUES
            ('MN', 1, 10, 10004, 2.5, NULL, 'SRID=2263;POLYGON((0 0,1 0,1 1,0 0))'),
            ('BK', 2, NULL, NULL, NULL, 'x',
             'SRID=2263;MULTIPOLYGON(((0 0,2 0,2 2,0 0)))');
        """
    )
    path = tmp_path / "lots.parquet"
    n = pg.query_to_typed_parquet(
        f"SELECT * FROM {table} ORDER BY block", path, geom_column="geom"
    )

    assert n == 2
    parquet = pq.ParquetFile(path)
    schema = parquet.schema_arrow
    assert schema.field("borough").type == pa.string()
    assert not schema.field("borough").nullable
    assert schema.field("borough").metadata == {b"GDAL:OGR:width": b"2"}
    assert schema.field("block").type == pa.int32()
    assert schema.field("lot").type == pa.int16()
    assert schema.field("zipcode").type == pa.decimal128(10, 0)
    assert schema.field("zipcode").metadata == {b"GDAL:OGR:width": b"10"}
    assert schema.field("numfloors").type == pa.decimal128(19, 7)
    geo = json.loads(parquet.metadata.metadata[b"geo"])
    # Polygon and MultiPolygon in one column come out MultiPolygon
    assert geo["columns"]["geom"]["geometry_types"] == ["MultiPolygon"]
    assert geo["columns"]["geom"]["crs"]["id"]["code"] == 2263
    rows = parquet.read().to_pylist()
    assert rows[0]["zipcode"] == Decimal(10004)
    assert rows[0]["numfloors"] == Decimal("2.5")
    assert rows[1]["lot"] is None
    assert shapely.from_wkb(rows[0]["geom"]).geom_type == "MultiPolygon"

    # a select list: computed columns are nullable, with no width
    n = pg.query_to_typed_parquet(
        f"SELECT block::bigint AS block, borough FROM {table} WHERE lot IS NOT NULL",
        tmp_path / "subset.parquet",
    )
    subset = pq.read_schema(tmp_path / "subset.parquet")
    assert n == 1
    assert subset.field("block").type == pa.int64()
    assert b"geo" not in (subset.metadata or {})

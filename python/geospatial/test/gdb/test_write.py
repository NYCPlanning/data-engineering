"""Folding parquet layers into a zipped FGDB."""

from pathlib import Path

import geopandas as gpd
import pandas as pd
import pyogrio
from shapely.geometry import MultiPolygon, Polygon

from dcpy.geospatial.gdb.write import (
    ParquetLayer,
    layer_geometry_type,
    write_gdb_from_parquet,
)


def test_write_gdb_from_parquet(tmp_path: Path):
    square = MultiPolygon([Polygon([(0, 0), (1, 0), (1, 1), (0, 1)])])
    gpd.GeoDataFrame({"code": ["a"]}, geometry=[square], crs="EPSG:2263").to_parquet(
        tmp_path / "districts.parquet"
    )
    # "blank" is all-null, i.e. Arrow's null type in parquet
    pd.DataFrame({"name": ["x", "y"], "blank": [None, None]}).to_parquet(
        tmp_path / "names.parquet"
    )

    out = write_gdb_from_parquet(
        [
            ParquetLayer("districts", tmp_path / "districts.parquet"),
            ParquetLayer("names", tmp_path / "names.parquet"),
        ],
        tmp_path / "out" / "things.gdb.zip",
    )

    assert out.exists()
    gdb = f"/vsizip/{out}/things.gdb"
    assert [name for name, _ in pyogrio.list_layers(gdb)] == ["districts", "names"]
    districts = pyogrio.read_dataframe(gdb, layer="districts")
    assert districts.crs.to_epsg() == 2263
    # GDAL's default FGDB xy grid snaps coordinates (pass the source grid as
    # layer_options to round-trip exactly, as below)
    assert districts.geometry.iloc[0].hausdorff_distance(square) < 1e-4
    assert districts["code"].tolist() == ["a"]
    assert layer_geometry_type(tmp_path / "districts.parquet") == "MultiPolygon"
    assert layer_geometry_type(tmp_path / "names.parquet") is None
    info = pyogrio.read_info(gdb, layer="names")
    assert info["geometry_type"] is None
    assert info["features"] == 2


def test_layer_options_set_the_xy_grid(tmp_path: Path):
    square = MultiPolygon([Polygon([(0, 0), (1, 0), (1, 1), (0, 1)])])
    gpd.GeoDataFrame(geometry=[square], crs="EPSG:2263").to_parquet(
        tmp_path / "d.parquet"
    )
    grid = {
        "XYSCALE": "10000",
        "XORIGIN": "-100",
        "YORIGIN": "-100",
        "XYTOLERANCE": "0.001",
    }
    out = write_gdb_from_parquet(
        [ParquetLayer("d", tmp_path / "d.parquet", layer_options=grid)],
        tmp_path / "d.gdb.zip",
    )
    geom = pyogrio.read_dataframe(f"/vsizip/{out}/d.gdb").geometry.iloc[0]
    assert geom.hausdorff_distance(square) == 0


def test_field_widths_and_not_null_from_parquet(tmp_path: Path):
    """A typed parquet's string widths (GDAL:OGR:width) and non-nullable fields make the
    FGDB fields ogr2ogr makes from the Postgres columns: String(2) NOT NULL, Int16."""
    import pyarrow as pa
    import pyarrow.parquet as pq
    from pyogrio.raw import open_arrow

    fields: list[pa.Field] = [
        pa.field(
            "Borough",
            pa.string(),
            nullable=False,
            metadata={b"GDAL:OGR:width": b"2", b"pandas": b"dropped"},
        ),
        pa.field("Lot", pa.int16()),
    ]
    schema = pa.schema(fields)
    pq.write_table(
        pa.table([pa.array(["MN"]), pa.array([1], pa.int16())], schema=schema),
        tmp_path / "t.parquet",
    )
    out = write_gdb_from_parquet(
        [ParquetLayer("lots", tmp_path / "t.parquet")], tmp_path / "lots.gdb.zip"
    )
    with open_arrow(f"/vsizip/{out}/lots.gdb", use_pyarrow=True) as (_, reader):
        written = {f.name: f for f in reader.schema}
    assert written["Borough"].metadata == {b"GDAL:OGR:width": b"2"}
    assert not written["Borough"].nullable
    assert written["Lot"].type == pa.int16()


def test_decimals_as_the_nearest_double(tmp_path: Path):
    """A decimal is written as the double its text parses to (23.92, not GDAL's or
    Arrow's 23.919999999999998), as ogr2ogr writes a Postgres numeric."""
    from decimal import Decimal

    import pyarrow as pa
    import pyarrow.parquet as pq
    from pyogrio.raw import read_arrow

    values = [Decimal("23.92"), Decimal("102223293"), Decimal("0.33"), None]
    pq.write_table(
        pa.table({"x": pa.array(values, pa.decimal128(19, 7))}), tmp_path / "t.parquet"
    )
    out = write_gdb_from_parquet(
        [ParquetLayer("t", tmp_path / "t.parquet")], tmp_path / "t.gdb.zip"
    )
    _, table = read_arrow(f"/vsizip/{out}/t.gdb", layer="t")
    assert table["x"].to_pylist() == [23.92, 102223293.0, 0.33, None]

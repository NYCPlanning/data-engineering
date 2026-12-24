"""Writing a GeoParquet layer as a zipped shapefile."""

import json
import zipfile
from pathlib import Path

import geopandas as gpd
import pyarrow as pa
import pyarrow.parquet as pq
import pyogrio
import pytest
import shapely
from shapely.geometry import MultiPolygon, Polygon

from dcpy.geospatial.curves.recurve import curved_geo_schema
from dcpy.geospatial.shapefile_write import (
    dbf_field_types,
    esri_field_names,
    fgdb_field_names,
    write_shapefile_from_parquet,
)

SQUARE = MultiPolygon([Polygon([(0, 0), (1, 0), (1, 1), (0, 1)])])


def test_esri_field_names():
    # the prod atomic polygons shapefile's names, cut from the gdb layer's
    assert esri_field_names(
        [
            "BOROUGH",
            "CENSUSBLOCK_2000",
            "CENSUSBLOCK_2000_SUFFIX",
            "CENSUSTRACT_2000",
            "CENSUSBLOCK_2010",
            "CENSUSTRACT_2010",
            "SHAPE_Length",
        ]
    ) == {
        "BOROUGH": "BOROUGH",
        "CENSUSBLOCK_2000": "CENSUSBLOC",
        "CENSUSBLOCK_2000_SUFFIX": "CENSUSBL_1",
        "CENSUSTRACT_2000": "CENSUSTRAC",
        "CENSUSBLOCK_2010": "CENSUSBL_2",
        "CENSUSTRACT_2010": "CENSUSTR_1",
        "SHAPE_Length": "SHAPE_Leng",
    }


def test_esri_field_names_collide_case_insensitively():
    assert esri_field_names(["abcdefghijK", "ABCDEFGHIJk"]) == {
        "abcdefghijK": "abcdefghij",
        "ABCDEFGHIJk": "ABCDEFGH_1",
    }


def test_fgdb_field_names():
    # as the prod nyap shapefile: FGDB shape fields last, ArcGIS's names
    assert list(
        fgdb_field_names(
            ["SHAPE_Length", "SHAPE_Area", "BOROUGH", "CENSUSTRACT_2000"]
        ).items()
    ) == [
        ("BOROUGH", "BOROUGH"),
        ("CENSUSTRACT_2000", "CENSUSTRAC"),
        ("SHAPE_Length", "Shape_Leng"),
        ("SHAPE_Area", "Shape_Area"),
    ]


def _districts(path: Path) -> Path:
    gpd.GeoDataFrame(
        {
            "SchoolDist": pa.array([1, 2], pa.int16()).to_pandas(),
            "BoroName": ["Bronx", "Queens"],
            "blank": [None, None],
            "SHAPE_Length": [4.0, 4.0],
        },
        geometry=[SQUARE, SQUARE],
        crs="EPSG:2263",
    ).to_parquet(path)
    return path


def test_write_shapefile_from_parquet(tmp_path: Path):
    src = _districts(tmp_path / "nysd.parquet")
    out = tmp_path / "out" / "nysd.zip"

    n = write_shapefile_from_parquet(
        src,
        out,
        field_names={"BoroName": "BoroName", "SchoolDist": "SchoolDist"},
        zip_folder="nysd_26c",
        metadata_xml="<metadata/>",
    )

    assert n == 2
    with zipfile.ZipFile(out) as zf:
        names = sorted(zf.namelist())
        assert zf.read("nysd_26c/nysd.shp.xml") == b"<metadata/>"
    assert {"nysd_26c/nysd.shp", "nysd_26c/nysd.dbf", "nysd_26c/nysd.prj"} <= set(names)
    shp = f"/vsizip/{out}/nysd_26c/nysd.shp"
    info = pyogrio.read_info(shp)
    # field order follows field_names; unlisted columns are dropped
    assert list(info["fields"]) == ["BoroName", "SchoolDist"]
    assert info["geometry_type"] == "Polygon"
    gdf = pyogrio.read_dataframe(shp)
    assert gdf.crs.to_epsg() == 2263
    assert gdf["SchoolDist"].tolist() == [1, 2]
    assert gdf.geometry.iloc[0].equals(SQUARE.geoms[0])


def test_metadata_from_written_field_types(tmp_path: Path):
    out = tmp_path / "nysd.zip"
    seen = {}

    def xml(field_types: dict[str, str]) -> str:
        seen.update(field_types)
        return "<metadata/>"

    write_shapefile_from_parquet(
        _districts(tmp_path / "nysd.parquet"), out, metadata_xml=xml
    )

    # the Esri types ArcGIS reads the DBF's fields as, not the parquet's
    assert seen == {
        "SchoolDist": "Integer",
        "BoroName": "String",
        "blank": "String",
        "SHAPE_Leng": "Double",
    }
    with zipfile.ZipFile(out) as zf:
        assert zf.read("nysd.shp.xml") == b"<metadata/>"


def _dbf(path: Path, fields: list[tuple[str, str, int, int]]) -> Path:
    header_length = 32 + 32 * len(fields) + 1
    header = bytearray(32)
    header[0] = 3
    header[8:10] = header_length.to_bytes(2, "little")
    for name, kind, width, decimals in fields:
        descriptor = bytearray(32)
        descriptor[: len(name)] = name.encode("ascii")
        descriptor[11] = ord(kind)
        descriptor[16], descriptor[17] = width, decimals
        header += descriptor
    path.write_bytes(bytes(header) + b"\x0d")
    return path


def test_dbf_field_types(tmp_path: Path):
    dbf = _dbf(
        tmp_path / "t.dbf",
        [
            ("Name", "C", 50, 0),
            ("Created", "D", 8, 0),
            ("Short", "N", 4, 0),
            ("Long", "N", 9, 0),
            ("Big", "N", 18, 0),
            ("Small", "N", 6, 2),
            ("Area", "N", 24, 15),
            ("Fl", "F", 13, 11),
        ],
    )
    assert dbf_field_types(dbf) == {
        "Name": "String",
        "Created": "Date",
        "Short": "SmallInteger",
        "Long": "Integer",
        "Big": "Double",
        "Small": "Single",
        "Area": "Double",
        "Fl": "Double",
    }


def test_dbf_field_types_rejects_unknown_type(tmp_path: Path):
    with pytest.raises(ValueError, match="DBF type 'L'"):
        dbf_field_types(_dbf(tmp_path / "t.dbf", [("Flag", "L", 1, 0)]))


def test_default_field_names_and_null_columns(tmp_path: Path):
    out = tmp_path / "nysd.zip"
    write_shapefile_from_parquet(_districts(tmp_path / "nysd.parquet"), out)
    info = pyogrio.read_info(f"/vsizip/{out}/nysd.shp")
    assert list(info["fields"]) == ["SchoolDist", "BoroName", "blank", "SHAPE_Leng"]


def test_no_cpg_and_zero_ldid(tmp_path: Path):
    # as prod's shapefiles: no codepage declared anywhere
    out = tmp_path / "nysd.zip"
    write_shapefile_from_parquet(_districts(tmp_path / "nysd.parquet"), out)
    with zipfile.ZipFile(out) as zf:
        assert not [n for n in zf.namelist() if n.lower().endswith(".cpg")]
        dbf = zf.read("nysd.dbf")
    assert dbf[29] == 0  # language driver ID
    gdf = pyogrio.read_dataframe(f"/vsizip/{out}/nysd.shp")
    assert gdf["BoroName"].tolist() == ["Bronx", "Queens"]


def test_rejects_non_ascii_text(tmp_path: Path):
    src = tmp_path / "nysd.parquet"
    gpd.GeoDataFrame(
        {"BoroName": ["Bronx", "Queéns", "Ñ"], "Code": ["a", "b", "c"]},
        geometry=[SQUARE] * 3,
        crs="EPSG:2263",
    ).to_parquet(src)
    out = tmp_path / "nysd.zip"
    with pytest.raises(
        ValueError, match=r"nysd.*BoroName: 2 row\(s\), e\.g\. 'Queéns'"
    ):
        write_shapefile_from_parquet(src, out)
    assert not out.exists()
    # a column that isn't written isn't checked
    write_shapefile_from_parquet(src, out, field_names={"Code": "Code"})


def test_rejects_bad_field_names(tmp_path: Path):
    src = _districts(tmp_path / "nysd.parquet")
    with pytest.raises(ValueError, match="longer than 10"):
        write_shapefile_from_parquet(
            src, tmp_path / "a.zip", field_names={"SHAPE_Length": "SHAPE_Length"}
        )
    with pytest.raises(ValueError, match="Duplicate"):
        write_shapefile_from_parquet(
            src,
            tmp_path / "a.zip",
            field_names={"BoroName": "name", "SchoolDist": "NAME"},
        )
    with pytest.raises(ValueError, match="not in"):
        write_shapefile_from_parquet(
            src, tmp_path / "a.zip", field_names={"nope": "nope"}
        )


def test_curves_are_linearized(tmp_path: Path):
    # a half-disc, CurvePolygon(CompoundCurve(arc (0,0)-(1,1)-(2,0), line back)), as
    # ISO WKB in a re-curved file (shapely can't build curves)
    wkb = _curve_polygon_wkb()
    linear = tmp_path / "linear.parquet"
    gpd.GeoDataFrame({"id": [1]}, geometry=[SQUARE], crs="EPSG:2263").to_parquet(linear)
    schema, geom_col = curved_geo_schema(pq.ParquetFile(str(linear)))
    table = pa.table(
        {"id": pa.array([1], pa.int64()), geom_col: pa.array([wkb], pa.binary())}
    )
    path = tmp_path / "curved.parquet"
    pq.write_table(table.cast(schema), path)

    out = tmp_path / "half.zip"
    write_shapefile_from_parquet(path, out)
    gdf = pyogrio.read_dataframe(f"/vsizip/{out}/half.shp")
    geom = gdf.geometry.iloc[0]
    assert geom.geom_type in ("Polygon", "MultiPolygon")
    # many vertices along the arc, area close to the half-disc's (pi / 2)
    assert shapely.get_num_coordinates(geom) > 10
    assert abs(geom.area - 3.14159 / 2) < 0.01


def _curve_polygon_wkb() -> bytes:
    import struct

    def point(x, y):
        return struct.pack("<dd", x, y)

    arc = struct.pack("<BII", 1, 8, 3) + point(0, 0) + point(1, 1) + point(2, 0)
    line = struct.pack("<BII", 1, 2, 2) + point(2, 0) + point(0, 0)
    compound = struct.pack("<BII", 1, 9, 2) + arc + line
    return struct.pack("<BII", 1, 10, 1) + compound


def _typed(path: Path) -> Path:
    """GeoParquet with typed columns and GDAL widths, as Postgres exports them
    (dcpy.utils.postgres_parquet)."""
    from decimal import Decimal

    def width(n: int) -> dict[bytes | str, bytes | str]:
        return {b"GDAL:OGR:width": str(n).encode()}

    fields: list[pa.Field] = [
        pa.field("Borough", pa.string(), nullable=False, metadata=width(2)),
        pa.field("ZipCode", pa.decimal128(10, 0), metadata=width(10)),
        pa.field("Lot", pa.decimal128(5, 0), metadata=width(5)),
        pa.field("NumFloors", pa.decimal128(19, 7)),
        pa.field("geom", pa.binary()),
    ]
    geo = {
        "version": "1.0.0",
        "primary_column": "geom",
        "columns": {"geom": {"encoding": "WKB", "geometry_types": ["MultiPolygon"]}},
    }
    schema = pa.schema(fields, metadata={b"geo": json.dumps(geo).encode()})
    table = pa.table(
        [
            pa.array(["MN"]),
            pa.array([Decimal(10001)], pa.decimal128(10, 0)),
            pa.array([Decimal(1)], pa.decimal128(5, 0)),
            pa.array([Decimal("2.5")], pa.decimal128(19, 7)),
            pa.array([shapely.to_wkb(SQUARE)]),
        ],
        schema=schema,
    )
    pq.write_table(table, path)
    return path


def test_field_widths_from_parquet_metadata(tmp_path: Path):
    """A typed parquet's widths make the DBF fields ogr2ogr makes from the Postgres
    columns: varchar(2) String(2), numeric(10,0) Integer64(10), numeric(19,7) Real(21.7)."""
    out = tmp_path / "typed.zip"
    write_shapefile_from_parquet(
        _typed(tmp_path / "typed.parquet"), out, crs="EPSG:2263"
    )
    data = tmp_path / "typed.dbf"
    with zipfile.ZipFile(out) as zf:
        data.write_bytes(zf.read("typed.dbf"))
    assert _dbf_fields(data) == {
        "Borough": ("C", 2, 0),
        "ZipCode": ("N", 10, 0),
        "Lot": ("N", 5, 0),
        "NumFloors": ("N", 21, 7),
    }


def _dbf_fields(dbf: Path) -> dict[str, tuple[str, int, int]]:
    data = dbf.read_bytes()
    fields = {}
    for offset in range(32, int.from_bytes(data[8:10], "little") - 1, 32):
        d = data[offset : offset + 32]
        if d[0] == 0x0D:
            break
        fields[d[:11].split(b"\x00")[0].decode()] = (chr(d[11]), d[16], d[17])
    return fields

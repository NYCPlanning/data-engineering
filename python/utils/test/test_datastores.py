from unittest.mock import patch

import geopandas as gpd
import pandas as pd
import pytest
from shapely.geometry import MultiPoint, MultiPolygon, Point, Polygon

from dcpy.utils import datastores


def _point_gdf(points: list[Point]) -> gpd.GeoDataFrame:
    return gpd.GeoDataFrame(
        {"id": range(len(points))}, geometry=points, crs="EPSG:4326"
    )


def test_normalize_to_single_geom_type_promotes_mixed_point_family():
    gdf = gpd.GeoDataFrame(
        {"id": [1, 2]},
        geometry=[Point(0, 0), MultiPoint([(1, 1), (2, 2)])],
        crs="EPSG:4326",
    )
    result = datastores._normalize_to_single_geom_type(gdf, "layer")
    assert set(result.geom_type) == {"MultiPoint"}


def test_normalize_to_single_geom_type_promotes_mixed_polygon_family():
    square = Polygon([(0, 0), (0, 1), (1, 1), (1, 0)])
    multi_square = MultiPolygon([square])
    gdf = gpd.GeoDataFrame(
        {"id": [1, 2]}, geometry=[square, multi_square], crs="EPSG:4326"
    )
    result = datastores._normalize_to_single_geom_type(gdf, "layer")
    assert set(result.geom_type) == {"MultiPolygon"}


def test_normalize_to_single_geom_type_keeps_null_geometries():
    square = Polygon([(0, 0), (0, 1), (1, 1), (1, 0)])
    gdf = gpd.GeoDataFrame(
        {"id": [1, 2, 3]},
        geometry=[square, MultiPolygon([square]), None],
        crs="EPSG:4326",
    )
    result = datastores._normalize_to_single_geom_type(gdf, "layer")
    assert result.geom_type.iloc[:2].tolist() == ["MultiPolygon", "MultiPolygon"]
    assert result.geometry.iloc[2] is None


def test_normalize_to_single_geom_type_leaves_already_uniform_data_alone():
    gdf = _point_gdf([Point(0, 0), Point(1, 1)])
    result = datastores._normalize_to_single_geom_type(gdf, "layer")
    assert set(result.geom_type) == {"Point"}


def test_normalize_to_single_geom_type_raises_on_mixed_families():
    square = Polygon([(0, 0), (0, 1), (1, 1), (1, 0)])
    gdf = gpd.GeoDataFrame(
        {"id": [1, 2]}, geometry=[Point(0, 0), square], crs="EPSG:4326"
    )
    with pytest.raises(ValueError, match="different families"):
        datastores._normalize_to_single_geom_type(gdf, "mixed_layer")


def test_write_shapefile_zip_raises_on_empty_frame(tmp_path):
    empty = _point_gdf([])
    with pytest.raises(ValueError, match="No features"):
        datastores.write_shapefile_zip(empty, "layer", tmp_path / "out.zip", tmp_path)


def test_write_shapefile_zip_produces_a_readable_zip(tmp_path):
    gdf = _point_gdf([Point(0, 0), Point(1, 1)])
    out_path = tmp_path / "out.shp.zip"
    datastores.write_shapefile_zip(gdf, "points", out_path, tmp_path)

    assert out_path.exists()
    read_back = gpd.read_file(out_path)
    assert len(read_back) == 2


def test_write_gdb_zip_writes_multiple_layers(tmp_path):
    points = _point_gdf([Point(0, 0), Point(1, 1)])
    table = pd.DataFrame({"id": [1, 2], "note": ["a", "b"]})
    out_path = tmp_path / "out.gdb.zip"

    datastores.write_gdb_zip(
        [("points_layer", points), ("plain_table", table)], out_path, tmp_path
    )

    assert out_path.exists()
    read_points = gpd.read_file(out_path, layer="points_layer")
    assert len(read_points) == 2
    read_table = gpd.read_file(out_path, layer="plain_table")
    assert len(read_table) == 2
    assert list(read_table["note"]) == ["a", "b"]


@pytest.mark.parametrize("filename", ["out.gdb.zip", "out.zip"])
def test_write_gdb_zip_names_the_gdb_folder_once(tmp_path, filename):
    import zipfile

    out_path = tmp_path / filename
    datastores.write_gdb_zip(
        [("points_layer", _point_gdf([Point(0, 0)]))], out_path, tmp_path
    )

    folders = {name.split("/")[0] for name in zipfile.ZipFile(out_path).namelist()}
    assert folders == {"out.gdb"}


def test_write_gdb_zip_raises_on_empty_layer_by_default(tmp_path):
    empty = _point_gdf([])
    with pytest.raises(ValueError, match="No rows to export"):
        datastores.write_gdb_zip(
            [("empty_layer", empty)], tmp_path / "out.gdb.zip", tmp_path
        )


def test_write_gdb_zip_writes_schema_only_for_allowed_empty_layer(tmp_path):
    empty = _point_gdf([])
    out_path = tmp_path / "out.gdb.zip"

    datastores.write_gdb_zip(
        [("empty_layer", empty)],
        out_path,
        tmp_path,
        allow_empty={"empty_layer"},
    )

    read_back = gpd.read_file(out_path, layer="empty_layer")
    assert len(read_back) == 0


def test_write_geoparquet_round_trips_geometry_and_crs(tmp_path):
    points = _point_gdf([Point(0, 0), Point(1, 1)])
    out_path = tmp_path / "out.parquet"

    datastores.write_geoparquet(points, "points", out_path)

    read_back = gpd.read_parquet(out_path)
    assert len(read_back) == 2
    assert read_back.crs == points.crs
    assert list(read_back.geom_type) == ["Point", "Point"]


def test_write_geoparquet_raises_on_empty_frame(tmp_path):
    with pytest.raises(ValueError, match="No features to export"):
        datastores.write_geoparquet(_point_gdf([]), "empty", tmp_path / "out.parquet")


def test_write_gpkg_writes_multiple_layers(tmp_path):
    points = _point_gdf([Point(0, 0), Point(1, 1)])
    table = pd.DataFrame({"id": [1, 2], "note": ["a", "b"]})
    out_path = tmp_path / "out.gpkg"

    datastores.write_gpkg([("points_layer", points), ("plain_table", table)], out_path)

    read_points = gpd.read_file(out_path, layer="points_layer")
    assert len(read_points) == 2
    read_table = gpd.read_file(out_path, layer="plain_table")
    assert list(read_table["note"]) == ["a", "b"]


def test_write_gpkg_replaces_existing_file(tmp_path):
    import pyogrio

    out_path = tmp_path / "out.gpkg"
    datastores.write_gpkg([("stale", _point_gdf([Point(0, 0)]))], out_path)
    datastores.write_gpkg([("fresh", _point_gdf([Point(1, 1)]))], out_path)

    assert [name for name, _ in pyogrio.list_layers(out_path)] == ["fresh"]


def test_filter_geometry_type_drops_null_geometry_with_warning():
    gdf = _point_gdf([Point(0, 0), None, Point(1, 1)])

    with patch.object(datastores.logger, "warning") as warning:
        result = datastores.filter_geometry_type(gdf, "points", "mytable")

    assert len(result) == 2
    assert (
        "Dropping 1 row(s) with no geometry from 'mytable'" in warning.call_args[0][0]
    )


def test_filter_geometry_type_without_null_geometry_does_not_warn():
    gdf = _point_gdf([Point(0, 0)])

    with patch.object(datastores.logger, "warning") as warning:
        datastores.filter_geometry_type(gdf, "points", "mytable")

    warning.assert_not_called()


def test_filter_geometry_type_raises_on_unknown_family():
    with pytest.raises(ValueError, match="Unknown geometry_type 'point'"):
        datastores.filter_geometry_type(_point_gdf([Point(0, 0)]), "point", "mytable")


def test_apply_integer_dtypes_keeps_whole_numbers_and_nulls():
    df = pd.DataFrame({"cd": [101.0, None, 503.0], "name": ["a", "b", "c"]})
    result = datastores.apply_integer_dtypes(df, {"cd": "Int16", "missing": "Int32"})
    assert str(result["cd"].dtype) == "Int16"
    assert result["cd"].tolist()[0] == 101
    assert result["cd"].isna().tolist() == [False, True, False]
    assert result["name"].tolist() == ["a", "b", "c"]


def test_write_gdb_zip_keeps_integer_types_and_geometry_name(tmp_path):
    import pyogrio

    gdf = gpd.GeoDataFrame(
        {"cd": pd.array([101, None], dtype="Int16"), "lot": [1.5, 2.0]},
        geometry=[Point(0, 0), Point(1, 1)],
        crs="EPSG:2263",
    )
    path = tmp_path / "out.gdb.zip"
    datastores.write_gdb_zip(
        [("layer", gdf)],
        path,
        tmp_path,
        layer_options={"layer": {"GEOMETRY_NAME": "Shape"}},
    )
    info = pyogrio.read_info(str(path), layer="layer")
    assert dict(zip(info["fields"], info["dtypes"])) == {
        "cd": "int16",
        "lot": "float64",
    }
    assert info["geometry_name"] == "Shape"


def test_write_gdb_zip_defaults_unchanged_without_layer_options(tmp_path):
    import pyogrio

    path = tmp_path / "out.gdb.zip"
    datastores.write_gdb_zip([("layer", _point_gdf([Point(0, 0)]))], path, tmp_path)
    assert pyogrio.read_info(str(path), layer="layer")["geometry_name"] == "SHAPE"

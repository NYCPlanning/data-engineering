import tempfile
import zipfile
from pathlib import Path
from unittest.mock import MagicMock, patch

import geopandas as gpd
import pytest
from shapely import LineString, MultiPolygon, Point, Polygon

from dcpy.lifecycle.builds.export import (
    export,
    export_dataset_from_duckdb,
    export_geodataset_from_postgres,
    zip_groups,
)
from dcpy.lifecycle.builds.models import ExportFormat
from dcpy.utils import duckdb as duckdb_utils

_point_row = {"id": 1, "geometry": Point(0, 0)}
_polygon_row = {
    "id": 2,
    "geometry": MultiPolygon([Polygon([(0, 0), (1, 0), (1, 1), (0, 1), (0, 0)])]),
}
_mixed_gdf = gpd.GeoDataFrame(
    [_point_row, _polygon_row], geometry="geometry", crs="EPSG:4326"
)


def _make_pg_client(gdf: gpd.GeoDataFrame) -> MagicMock:
    client = MagicMock()
    client.read_table_gdf.return_value = gdf
    return client


def _read_shapefile_from_zip(zip_path: Path) -> gpd.GeoDataFrame:
    """Extract zip to a temp dir and read the shapefile inside."""
    with tempfile.TemporaryDirectory() as tmp:
        with zipfile.ZipFile(zip_path) as zf:
            zf.extractall(tmp)
        shp_files = list(Path(tmp).rglob("*.shp"))
        assert shp_files, f"No .shp found in {zip_path}"
        return gpd.read_file(shp_files[0])


def test_shapefile_export_no_filter(tmp_path):
    # Shapefiles support only one geometry type per layer; use a homogeneous GDF
    points_gdf = _mixed_gdf[_mixed_gdf.geom_type == "Point"].copy()
    out = tmp_path / "out.zip"
    export_geodataset_from_postgres(
        table_name="mytable",
        file_path=out,
        format=ExportFormat.shapefile,
        pg_client=_make_pg_client(points_gdf),
    )
    result = _read_shapefile_from_zip(out)
    assert len(result) == 1
    assert result.geom_type.iloc[0] == "Point"


def test_shapefile_export_mixed_raises(tmp_path):
    """Shapefile export with point+polygon mix raises a clear error."""
    out = tmp_path / "out.zip"
    with pytest.raises(ValueError, match="different families"):
        export_geodataset_from_postgres(
            table_name="mytable",
            file_path=out,
            format=ExportFormat.shapefile,
            pg_client=_make_pg_client(_mixed_gdf.copy()),
        )


def test_shapefile_export_point_and_multipoint(tmp_path):
    """Point and MultiPoint in the same column are normalized to MultiPoint and exported."""
    from shapely import MultiPoint

    mixed_points_gdf = gpd.GeoDataFrame(
        [
            {"id": 1, "geometry": Point(0, 0)},
            {"id": 2, "geometry": MultiPoint([(1, 1), (2, 2)])},
        ],
        geometry="geometry",
        crs="EPSG:4326",
    )
    out = tmp_path / "out.zip"
    export_geodataset_from_postgres(
        table_name="mytable",
        file_path=out,
        format=ExportFormat.shapefile,
        pg_client=_make_pg_client(mixed_points_gdf),
    )
    result = _read_shapefile_from_zip(out)
    assert len(result) == 2
    assert set(result.geom_type) == {"MultiPoint"}


def test_shapefile_export_points(tmp_path):
    out = tmp_path / "points.zip"
    export_geodataset_from_postgres(
        table_name="mytable",
        file_path=out,
        format=ExportFormat.shapefile,
        pg_client=_make_pg_client(_mixed_gdf.copy()),
        geometry_type="points",
    )
    result = _read_shapefile_from_zip(out)
    assert len(result) == 1
    assert result.geom_type.iloc[0] == "Point"


def test_shapefile_export_polygons(tmp_path):
    out = tmp_path / "polygons.zip"
    export_geodataset_from_postgres(
        table_name="mytable",
        file_path=out,
        format=ExportFormat.shapefile,
        pg_client=_make_pg_client(_mixed_gdf.copy()),
        geometry_type="polygons",
    )
    result = _read_shapefile_from_zip(out)
    assert len(result) == 1
    assert result.geom_type.iloc[0] in ("Polygon", "MultiPolygon")


def test_shapefile_export_filter_returns_empty_raises(tmp_path):
    """Shapefile export raises when geometry_type filter matches no rows."""
    points_only_gdf = _mixed_gdf[_mixed_gdf.geom_type == "Point"].copy()
    out = tmp_path / "out.zip"
    with pytest.raises(ValueError, match="No features to export"):
        export_geodataset_from_postgres(
            table_name="mytable",
            file_path=out,
            format=ExportFormat.shapefile,
            pg_client=_make_pg_client(points_only_gdf),
            geometry_type="polygons",  # filter matches zero rows
        )


def test_gdb_export(tmp_path):
    points_gdf = _mixed_gdf[_mixed_gdf.geom_type == "Point"].copy()
    out = tmp_path / "out.zip"
    export_geodataset_from_postgres(
        table_name="mytable",
        file_path=out,
        format=ExportFormat.gdb,
        pg_client=_make_pg_client(points_gdf),
        geometry_type="points",
        layer="mytable_points",
    )
    assert out.exists()
    # verify the named layer is readable from the zip
    result = gpd.read_file(f"zip://{out}!out.gdb", layer="mytable_points")
    assert len(result) == 1


def test_gdb_export_multi_table(tmp_path):
    """Multiple layers sharing a filename go into one GDB with separate named layers."""
    from dcpy.utils.datastores import write_gdb_zip

    points_gdf = _mixed_gdf[_mixed_gdf.geom_type == "Point"].copy()
    polygons_gdf = _mixed_gdf[_mixed_gdf.geom_type != "Point"].copy()

    out = tmp_path / "combined.zip"
    with tempfile.TemporaryDirectory() as tmp_str:
        write_gdb_zip(
            [("places", points_gdf), ("boundaries", polygons_gdf)],
            out,
            Path(tmp_str),
        )

    assert out.exists()
    places = gpd.read_file(f"zip://{out}!combined.gdb", layer="places")
    boundaries = gpd.read_file(f"zip://{out}!combined.gdb", layer="boundaries")
    assert len(places) == 1
    assert len(boundaries) == 1


def test_gdb_export_non_spatial_table(tmp_path):
    """A plain (non-spatial) DataFrame is written as a geometry-less GDB table,
    alongside spatial layers in the same file."""
    import pandas as pd

    from dcpy.utils.datastores import write_gdb_zip

    points_gdf = _mixed_gdf[_mixed_gdf.geom_type == "Point"].copy()
    table_df = pd.DataFrame({"nodeid": [1, 2, 3], "stname": ["A ST", "B AVE", "C PL"]})

    out = tmp_path / "combined.zip"
    with tempfile.TemporaryDirectory() as tmp_str:
        write_gdb_zip(
            [("node", points_gdf), ("node_stname", table_df)],
            out,
            Path(tmp_str),
        )

    assert out.exists()
    node = gpd.read_file(f"zip://{out}!combined.gdb", layer="node")
    node_stname = gpd.read_file(f"zip://{out}!combined.gdb", layer="node_stname")
    assert len(node) == 1
    assert len(node_stname) == 3
    # non-spatial layer round-trips its columns with no geometry
    assert list(node_stname.columns) == ["nodeid", "stname"]


def test_gdb_export_line(tmp_path):
    lines_gdf = gpd.GeoDataFrame(
        [{"id": 1, "geometry": LineString([(0, 0), (1, 1)])}],
        geometry="geometry",
        crs="EPSG:2263",
    )
    out = tmp_path / "out.zip"
    export_geodataset_from_postgres(
        table_name="mytable",
        file_path=out,
        format=ExportFormat.gdb,
        pg_client=_make_pg_client(lines_gdf),
        geometry_type="lines",
        layer="mytable_lines",
    )
    assert out.exists()
    result = gpd.read_file(f"zip://{out}!out.gdb", layer="mytable_lines")
    assert len(result) == 1
    assert result.geom_type.iloc[0] in ("LineString", "MultiLineString")


def test_gdb_export_mixed_geometry_raises(tmp_path):
    """GDB layer with mixed geometry types raises a clear error."""
    out = tmp_path / "out.zip"
    with pytest.raises(ValueError, match="different families"):
        export_geodataset_from_postgres(
            table_name="mytable",
            file_path=out,
            format=ExportFormat.gdb,
            pg_client=_make_pg_client(_mixed_gdf.copy()),
            layer="mixed",
        )


def test_default_filename_shapefile(tmp_path):
    """export() should generate name.zip (not name.shp) for shapefile format."""
    recipe_path = tmp_path / "recipe.lock.yml"
    recipe_path.write_text(
        """\
name: Test Product
product: test
version: 24Q1
inputs:
  datasets: []
exports:
  output_folder: {output_folder}
  datasets:
  - name: mytable
    format: shp
""".format(output_folder=str(tmp_path / "output"))
    )

    with patch(
        "dcpy.lifecycle.builds.export.export_dataset_from_postgres"
    ) as mock_export:
        mock_export.return_value = None
        export(recipe_path, pg_client=MagicMock())

    assert mock_export.called
    call_kwargs = mock_export.call_args
    file_path: Path = (
        call_kwargs[1]["file_path"] if call_kwargs[1] else call_kwargs[0][1]
    )
    assert file_path.suffix == ".zip", f"Expected .zip suffix, got {file_path.suffix}"
    assert "mytable" in file_path.name


def test_default_filename_gdb(tmp_path):
    """export() should generate name.zip (not name.gdb) for gdb format."""
    recipe_path = tmp_path / "recipe.lock.yml"
    recipe_path.write_text(
        """\
name: Test Product
product: test
version: 24Q1
inputs:
  datasets: []
exports:
  output_folder: {output_folder}
  datasets:
  - name: mytable
    format: gdb
    custom:
      layer: mylayer
""".format(output_folder=str(tmp_path / "output"))
    )

    # GDB entries bypass export_dataset_from_postgres; patch write_gdb_zip directly
    with patch("dcpy.utils.datastores.write_gdb_zip") as mock_write:
        with patch("dcpy.lifecycle.builds.export._read_filtered_gdf") as mock_read:
            mock_read.return_value = _mixed_gdf[_mixed_gdf.geom_type == "Point"].copy()
            export(recipe_path, pg_client=MagicMock())

    assert mock_write.called
    file_path: Path = mock_write.call_args[0][1]
    assert file_path.suffix == ".zip", f"Expected .zip suffix, got {file_path.suffix}"
    assert "mytable" in file_path.name


_MINIMAL_RECIPE = """\
name: Test Product
product: test
version: 24Q1
inputs:
  datasets: []
exports:
  output_folder: {output_folder}
  datasets: []
"""


def test_export_copies_target_dir_when_present(tmp_path):
    """export() zips the dbt target/ sibling directory into diagnostics/dbt.zip."""
    output_folder = tmp_path / "output"
    recipe_path = tmp_path / "recipe.lock.yml"
    recipe_path.write_text(_MINIMAL_RECIPE.format(output_folder=str(output_folder)))

    target_dir = tmp_path / "target"
    target_dir.mkdir()
    (target_dir / "run_results.json").write_text('{"results": []}')
    compiled_dir = target_dir / "compiled"
    compiled_dir.mkdir()
    (compiled_dir / "x.sql").write_text("select 1")

    export(recipe_path, pg_client=MagicMock())

    # target/ now goes to diagnostics/dbt.zip
    zip_path = output_folder / "diagnostics" / "dbt.zip"
    assert zip_path.exists()
    assert zip_path.is_file()
    # Verify contents are in the zip
    with zipfile.ZipFile(zip_path) as zf:
        names = zf.namelist()
        assert "run_results.json" in names
        assert "compiled/x.sql" in names


def test_export_warns_when_target_dir_missing(tmp_path):
    """export() logs a debug message and continues when target/ does not exist."""
    output_folder = tmp_path / "output"
    recipe_path = tmp_path / "recipe.lock.yml"
    recipe_path.write_text(_MINIMAL_RECIPE.format(output_folder=str(output_folder)))

    with patch("dcpy.lifecycle.builds.export.logger") as mock_logger:
        export(recipe_path, pg_client=MagicMock())

    # dbt.zip should not exist in diagnostics/ since target/ wasn't created
    assert not (output_folder / "diagnostics" / "dbt.zip").exists()
    # Check debug logs for missing artifact directory message
    debug_calls = [str(call) for call in mock_logger.debug.call_args_list]
    assert any("target" in msg for msg in debug_calls)


def test_csv_export_from_duckdb(tmp_path):
    client = duckdb_utils.DuckDBClient(
        db_path=tmp_path / "test.duckdb", schema="test_schema"
    )
    client.conn.execute("CREATE TABLE test_schema.mytable AS SELECT 1 AS a, 'x' AS b")

    out = tmp_path / "mytable.csv"
    export_dataset_from_duckdb(
        table_name="mytable",
        file_path=out,
        format=ExportFormat.csv,
        duckdb_client=client,
    )

    assert out.read_text() == "a,b\n1,x\n"
    client.close()


def test_parquet_export_from_duckdb(tmp_path):
    import pandas as pd

    client = duckdb_utils.DuckDBClient(
        db_path=tmp_path / "test.duckdb", schema="test_schema"
    )
    client.conn.execute("CREATE TABLE test_schema.mytable AS SELECT 1 AS a, 'x' AS b")

    out = tmp_path / "mytable.parquet"
    export_dataset_from_duckdb(
        table_name="mytable",
        file_path=out,
        format=ExportFormat.parquet,
        duckdb_client=client,
    )

    result = pd.read_parquet(out)
    assert result.to_dict("records") == [{"a": 1, "b": "x"}]
    client.close()


def test_dat_export_from_duckdb_uses_crlf_no_header(tmp_path):
    client = duckdb_utils.DuckDBClient(
        db_path=tmp_path / "test.duckdb", schema="test_schema"
    )
    client.conn.execute("CREATE TABLE test_schema.mytable AS SELECT 1 AS a, 'x' AS b")

    out = tmp_path / "mytable.dat"
    export_dataset_from_duckdb(
        table_name="mytable",
        file_path=out,
        format=ExportFormat.dat,
        duckdb_client=client,
    )

    assert out.read_bytes() == b"1,x\r\n"
    client.close()


@pytest.mark.parametrize(
    "format, expected",
    [
        (ExportFormat.csv, b"a,b\n1,z\n2,y\n3,x\n"),
        (ExportFormat.dat, b"1,z\r\n2,y\r\n3,x\r\n"),
    ],
)
def test_no_layout_export_from_duckdb_honors_order_by(tmp_path, format, expected):
    client = duckdb_utils.DuckDBClient(
        db_path=tmp_path / "test.duckdb", schema="test_schema"
    )
    client.conn.execute(
        "CREATE TABLE test_schema.mytable AS "
        "SELECT * FROM (VALUES (3, 'x'), (1, 'z'), (2, 'y')) t(a, b)"
    )

    out = tmp_path / "mytable.out"
    export_dataset_from_duckdb(
        table_name="mytable",
        file_path=out,
        format=format,
        duckdb_client=client,
        order_by="b DESC",
    )

    assert out.read_bytes() == expected
    client.close()


def test_parquet_export_from_duckdb_honors_order_by(tmp_path):
    import pandas as pd

    client = duckdb_utils.DuckDBClient(
        db_path=tmp_path / "test.duckdb", schema="test_schema"
    )
    client.conn.execute(
        "CREATE TABLE test_schema.mytable AS SELECT * FROM (VALUES (2), (3), (1)) t(a)"
    )

    out = tmp_path / "mytable.parquet"
    export_dataset_from_duckdb(
        table_name="mytable",
        file_path=out,
        format=ExportFormat.parquet,
        duckdb_client=client,
        order_by="a",
    )

    assert pd.read_parquet(out).a.tolist() == [1, 2, 3]
    client.close()


def test_geo_export_from_duckdb_rejects_order_by(tmp_path):
    client = duckdb_utils.DuckDBClient(
        db_path=tmp_path / "test.duckdb", schema="test_schema"
    )
    client.conn.execute("CREATE TABLE test_schema.mytable AS SELECT 1 AS a")

    with pytest.raises(ValueError, match="order_by"):
        export_dataset_from_duckdb(
            table_name="mytable",
            file_path=tmp_path / "out.gpkg",
            format=ExportFormat.geopackage,
            duckdb_client=client,
            order_by="a",
        )
    client.close()


def test_unsupported_format_from_duckdb_raises(tmp_path):
    client = duckdb_utils.DuckDBClient(
        db_path=tmp_path / "test.duckdb", schema="test_schema"
    )
    client.conn.execute("CREATE TABLE test_schema.mytable AS SELECT 1 AS a")

    with pytest.raises(NotImplementedError, match="unsupported_format"):
        export_dataset_from_duckdb(
            table_name="mytable",
            file_path=tmp_path / "out.zip",
            format="unsupported_format",
            duckdb_client=client,
        )
    client.close()


def test_export_routes_to_duckdb_when_recipe_uses_duckdb(tmp_path):
    """export() reads from DuckDB, not postgres, when the recipe's inputs all target DuckDB."""
    recipe_path = tmp_path / "recipe.lock.yml"
    recipe_path.write_text(
        """\
name: Test Product
product: test
version: 24Q1
inputs:
  datasets:
  - name: mytable
    destination: duckdb
exports:
  output_folder: {output_folder}
  datasets:
  - name: mytable
    format: csv
""".format(output_folder=str(tmp_path / "output"))
    )

    with patch(
        "dcpy.lifecycle.builds.export.export_dataset_from_duckdb"
    ) as mock_export:
        mock_export.return_value = None
        export(recipe_path, duckdb_client=MagicMock())

    assert mock_export.called


def test_postgres_export_defaults_to_standard_build_dir_not_recipe_lock_dir(
    tmp_path, monkeypatch
):
    """A postgres-backed build with no explicit output_folder and no BUILD_ENV_OUTPUT_DIR
    must default to the standard {product}/{version} build dir - not recipe_lock_path's own
    directory. Products (e.g. template) write build-stage artifacts like data dictionaries
    to that standard path via dcpy.lifecycle.config.get_build_dir() directly, independent of
    wherever recipe.lock.yml itself happens to live (e.g. inside the product's source dir in
    CI); export() has to agree with that same location or it silently won't find them."""
    monkeypatch.delenv("BUILD_ENV_OUTPUT_DIR", raising=False)
    lifecycle_dir = tmp_path / "lifecycle_data"
    monkeypatch.setenv("DCPY_LIFECYCLE_DATA_DIR", str(lifecycle_dir))

    # recipe.lock.yml lives somewhere other than the standard build dir, mirroring a real
    # product's checkout directory (e.g. products/template/recipe.lock.yml in CI).
    product_dir = tmp_path / "some_other_dir"
    product_dir.mkdir()
    recipe_path = product_dir / "recipe.lock.yml"
    recipe_path.write_text(
        """\
name: Test Product
product: test
version: 24Q1
inputs:
  datasets: []
exports:
  datasets: []
"""
    )

    export(recipe_path, pg_client=MagicMock())

    from dcpy.lifecycle.config import get_build_dir

    expected_output_folder = get_build_dir("test", "24Q1")
    assert expected_output_folder.exists()
    assert not (product_dir / "dataset_files").exists()


def test_duckdb_build_commands_and_export_agree_on_duckdb_path(tmp_path, monkeypatch):
    """Build commands and export run as separate processes from load. Without
    BUILD_ENV_OUTPUT_DIR, both must still resolve the duckdb file to the standard build dir,
    not recipe_lock_path's own directory."""
    import os

    from dcpy.lifecycle.builds import build, plan
    from dcpy.lifecycle.config import get_build_dir

    monkeypatch.delenv("BUILD_ENV_OUTPUT_DIR", raising=False)
    monkeypatch.setenv("DUCKDB_PATH", "placeholder")  # restored after _set_duckdb_path
    recipe_path = tmp_path / "recipe.lock.yml"
    recipe_path.write_text(
        """\
name: Test Product
product: test
version: 24Q1
inputs:
  datasets:
  - name: mytable
    destination: duckdb
exports:
  datasets:
  - name: mytable
    format: csv
"""
    )
    # no stage-dirs features: the duckdb file sits in the build root, as before
    expected = get_build_dir("test", "24Q1") / "test_24Q1.duckdb"

    build._set_duckdb_path(plan.recipe_from_yaml(recipe_path))
    assert os.environ["DUCKDB_PATH"] == str(expected)

    from dcpy.lifecycle.builds import engine as build_engine

    built = MagicMock()
    monkeypatch.setitem(build_engine._engines, "duckdb", None)  # restored after
    build_engine.register_engine("duckdb", built)
    with patch("dcpy.lifecycle.builds.export.export_dataset_from_duckdb"):
        export(recipe_path)
    assert built.call_args.kwargs["path"] == expected


def test_export_mixed_destinations_falls_back_to_postgres(tmp_path):
    """A recipe with both postgres- and duckdb-destined inputs falls back to the postgres
    export path (gdb/shapefile export and mixed-backend export aren't supported for DuckDB)."""
    recipe_path = tmp_path / "recipe.lock.yml"
    recipe_path.write_text(
        """\
name: Test Product
product: test
version: 24Q1
inputs:
  datasets:
  - name: pgtable
    destination: postgres
  - name: ducktable
    destination: duckdb
exports:
  output_folder: {output_folder}
  datasets:
  - name: pgtable
    format: csv
""".format(output_folder=str(tmp_path / "output"))
    )

    with patch(
        "dcpy.lifecycle.builds.export.export_dataset_from_postgres"
    ) as mock_export:
        mock_export.return_value = None
        export(recipe_path, pg_client=MagicMock())

    assert mock_export.called


def test_geoparquet_export(tmp_path):
    out = tmp_path / "out.parquet"
    export_geodataset_from_postgres(
        table_name="mytable",
        file_path=out,
        format=ExportFormat.geoparquet,
        pg_client=_make_pg_client(_mixed_gdf.copy()),
        geometry_type="polygons",
    )
    result = gpd.read_parquet(out)
    assert len(result) == 1
    assert result.geom_type.iloc[0] == "MultiPolygon"


def test_gpkg_entries_sharing_a_filename_become_layers_of_one_file(tmp_path):
    """export() groups gpkg entries by filename, like gdb, and writes an unzipped .gpkg."""
    import pyogrio

    output_folder = tmp_path / "output"
    recipe_path = tmp_path / "recipe.lock.yml"
    recipe_path.write_text(
        """\
name: Test Product
product: test
version: 24Q1
inputs:
  datasets: []
exports:
  output_folder: {output_folder}
  datasets:
  - name: places
    filename: combined.gpkg
    format: gpkg
    custom: {{ geometry_type: points }}
  - name: boundaries
    filename: combined.gpkg
    format: gpkg
    custom: {{ geometry_type: polygons }}
""".format(output_folder=str(output_folder))
    )

    pg_client = MagicMock()
    pg_client.read_table_gdf.return_value = _mixed_gdf.copy()
    export(recipe_path, pg_client=pg_client)

    out = output_folder / "dataset_files" / "combined.gpkg"
    assert [name for name, _ in pyogrio.list_layers(out)] == ["places", "boundaries"]


@pytest.mark.parametrize(
    "format, expected_name",
    [("gpkg", "mytable.gpkg"), ("geoparquet", "mytable.parquet")],
)
def test_default_filename_geo_formats(tmp_path, format, expected_name):
    recipe_path = tmp_path / "recipe.lock.yml"
    recipe_path.write_text(
        """\
name: Test Product
product: test
version: 24Q1
inputs:
  datasets: []
exports:
  output_folder: {output_folder}
  datasets:
  - name: mytable
    format: {format}
""".format(output_folder=str(tmp_path / "output"), format=format)
    )

    pg_client = MagicMock()
    pg_client.read_table_gdf.return_value = _mixed_gdf[
        _mixed_gdf.geom_type == "Point"
    ].copy()
    export(recipe_path, pg_client=pg_client)

    assert (tmp_path / "output" / "dataset_files" / expected_name).exists()


_LAYERED_RECIPE = """\
name: Test Product
product: test
version: 24Q1
inputs:
  datasets: []
exports:
  output_folder: {output_folder}
  datasets:
  - name: mytable
    filename: out.gpkg
    format: gpkg
    custom: {custom}
"""


def test_layered_export_keeps_geometry_by_default(tmp_path):
    recipe_path = tmp_path / "recipe.lock.yml"
    recipe_path.write_text(
        _LAYERED_RECIPE.format(output_folder=tmp_path / "output", custom="{}")
    )
    pg_client = MagicMock()
    pg_client.read_table_gdf.return_value = _mixed_gdf[
        _mixed_gdf.geom_type == "Point"
    ].copy()

    export(recipe_path, pg_client=pg_client)

    result = gpd.read_file(tmp_path / "output" / "dataset_files" / "out.gpkg")
    assert result.geom_type.iloc[0] == "Point"
    pg_client.read_table_df.assert_not_called()


def test_layered_export_spatial_false_writes_plain_table(tmp_path):
    import pandas as pd

    recipe_path = tmp_path / "recipe.lock.yml"
    recipe_path.write_text(
        _LAYERED_RECIPE.format(
            output_folder=tmp_path / "output", custom="{ spatial: false }"
        )
    )
    pg_client = MagicMock()
    pg_client.read_table_df.return_value = pd.DataFrame({"id": [1, 2]})

    export(recipe_path, pg_client=pg_client)

    result = gpd.read_file(tmp_path / "output" / "dataset_files" / "out.gpkg")
    assert list(result.columns) == ["id"]
    pg_client.read_table_gdf.assert_not_called()


def test_layered_export_spatial_false_with_geometry_type_raises(tmp_path):
    recipe_path = tmp_path / "recipe.lock.yml"
    recipe_path.write_text(
        _LAYERED_RECIPE.format(
            output_folder=tmp_path / "output",
            custom="{ spatial: false, geometry_type: points }",
        )
    )
    with pytest.raises(ValueError, match="spatial: false and geometry_type"):
        export(recipe_path, pg_client=MagicMock())


_NO_EXPORTS_RECIPE = """\
name: Test Product
product: test
version: 24Q1
build_name: 24Q1
inputs:
  datasets: []
"""
_NO_EXPORTS_STAGED_RECIPE = (
    _NO_EXPORTS_RECIPE
    + """\
stage_config:
  builds.qa:
    commands:
    - name: noop
      run: "true"
"""
)


@pytest.mark.parametrize(
    "recipe_text, subdir",
    [(_NO_EXPORTS_RECIPE, ""), (_NO_EXPORTS_STAGED_RECIPE, "build")],
    ids=["not_staged", "staged"],
)
def test_export_recipe_data_without_exports_uses_recipe_build_dir(
    tmp_path, monkeypatch, recipe_text, subdir
):
    """With no exports, the metadata is written to the build dir: the root for a recipe
    that doesn't use stage dirs, <root>/build for one that does."""
    from dcpy.lifecycle.builds import build

    for var in ("BUILD_ENV_OUTPUT_DIR", "BUILD_ENV_ROOT_DIR"):
        monkeypatch.delenv(var, raising=False)
    monkeypatch.setenv("DCPY_LIFECYCLE_DATA_DIR", str(tmp_path / "lifecycle_data"))
    recipe_path = tmp_path / "recipe.lock.yml"
    recipe_path.write_text(recipe_text)

    from dcpy.lifecycle.config import get_build_dir

    expected = get_build_dir("test", "24Q1") / subdir
    with patch("dcpy.lifecycle.builds.metadata.write_build_metadata") as write_meta:
        build.run_single_command(
            product_path=tmp_path / "test",
            recipe_lock_path=recipe_path,
            command_name="export_recipe_data",
        )
    assert expected.is_dir()
    assert write_meta.call_args.kwargs["output_folder"] == expected


def test_archived_recipe_with_acl_loads(tmp_path):
    """Lock files and build_metadata.json archived before ACLs were dropped say `acl`."""
    from dcpy.lifecycle.builds import plan
    from dcpy.lifecycle.builds.models import BuildMetadata

    lock = tmp_path / "recipe.lock.yml"
    lock.write_text(
        "name: x\nproduct: db-x\nacl: public-read\nversion: '1'\n"
        "inputs:\n  datasets: []\n"
    )
    recipe = plan.recipe_from_yaml(lock)
    assert "acl" not in recipe.model_dump()

    metadata = BuildMetadata(
        timestamp="2026-11-01T00:00:00",
        version="1",
        recipe={"name": "x", "product": "db-x", "acl": "private", "inputs": {}},
    )
    assert "acl" not in metadata.model_dump()["recipe"]


def test_plan_rejects_recipe_with_acl(tmp_path):
    from dcpy.lifecycle.builds import plan

    recipe = tmp_path / "recipe.yml"
    recipe.write_text("name: x\nproduct: db-x\nacl: private\ninputs:\n  datasets: []\n")
    with pytest.raises(ValueError, match="acl"):
        plan.plan_recipe(recipe, version="1")


def test_zip_groups_zips_only_marked_groups(tmp_path):
    recipe_path = tmp_path / "recipe.lock.yml"
    recipe_path.write_text(
        """\
name: Test Product
product: test
version: 24Q1
inputs:
  datasets:
  - name: mytable
    destination: duckdb
exports:
  groups:
    flat_files:
      zip: true
    other:
      zip: false
  datasets:
  - name: mytable
    group: flat_files
    format: csv
"""
    )
    stage = tmp_path / "stage"
    for group in ("flat_files", "other"):
        (stage / "dataset_files" / group).mkdir(parents=True)
        (stage / "dataset_files" / group / "a.txt").write_text("a")

    zipped = zip_groups(recipe_path, stage)

    assert zipped == [stage / "dataset_files" / "flat_files.zip"]
    assert not (stage / "dataset_files" / "flat_files").exists()
    assert (stage / "dataset_files" / "other" / "a.txt").exists()
    with zipfile.ZipFile(zipped[0]) as zf:
        assert zf.namelist() == ["a.txt"]


def test_size_report(tmp_path):
    import duckdb

    from dcpy.lifecycle.builds.build import size_report

    db = tmp_path / "build.duckdb"
    with duckdb.connect(str(db)) as conn:
        conn.execute("CREATE TABLE t AS SELECT range AS i FROM range(1000000)")
    report = size_report(db)
    assert report.startswith("DuckDB `build.duckdb`: ")
    assert "in use" in report and "free on disk" in report


def test_duckdb_size_report_missing_file(tmp_path):
    from dcpy.lifecycle.builds.build import size_report

    assert "not found" in size_report(tmp_path / "missing.duckdb")


def test_upload_failed_build(tmp_path):
    from dcpy.lifecycle.builds import build

    db = tmp_path / "build.duckdb"
    db.write_bytes(b"db")
    product = tmp_path / "product"
    (product / "target").mkdir(parents=True)
    (product / "target" / "run_results.json").write_text("{}")
    (product / "target" / "manifest.json").write_text("{}")
    (product / "logs" / "nested").mkdir(parents=True)
    (product / "logs" / "nested" / "dbt.log").write_text("log")

    uploaded = {}

    def fake_upload(build_path, recipe_lock_path):
        uploaded.update(
            {
                str(f.relative_to(build_path)): f.read_text()
                for f in build_path.rglob("*")
                if f.is_file()
            }
        )

    with (
        patch.object(build.plan, "recipe_from_yaml"),
        patch.object(build, "recipe_duckdb_path", return_value=db),
        patch.object(build, "upload_build", side_effect=fake_upload),
    ):
        build.upload_failed_build(tmp_path / "recipe.lock.yml", product)

    assert uploaded == {
        "failed/build.duckdb": "db",
        "failed/target/run_results.json": "{}",
        "failed/logs/nested/dbt.log": "log",
    }


def test_report_size_never_raises(tmp_path):
    from dcpy.lifecycle.builds.build import report_size

    report_size(tmp_path / "missing.lock.yml", "after build")


def _nullable_int_gdf() -> gpd.GeoDataFrame:
    # what read_table_gdf returns for a smallint column with a NULL: float64
    return gpd.GeoDataFrame(
        {"cd": [101.0, None], "name": ["a", "b"]},
        geometry=[Point(0, 0), Point(1, 1)],
        crs="EPSG:2263",
    )


def _field_types(path: str, layer: str | None = None) -> dict:
    import pyogrio

    info = pyogrio.read_info(path, layer=layer)
    return dict(zip(info["fields"], info["dtypes"]))


def test_shapefile_export_keeps_integer_types(tmp_path):
    client = _make_pg_client(_nullable_int_gdf())
    client.get_integer_column_dtypes.return_value = {"cd": "Int16"}
    out = tmp_path / "out.zip"
    export_geodataset_from_postgres(
        table_name="mytable",
        file_path=out,
        format=ExportFormat.shapefile,
        pg_client=client,
        geom_column="geometry",
        keep_integer_types=True,
    )
    assert _field_types(f"/vsizip/{out}")["cd"] == "int32"


def test_shapefile_export_without_option_is_unchanged(tmp_path):
    client = _make_pg_client(_nullable_int_gdf())
    out = tmp_path / "out.zip"
    export_geodataset_from_postgres(
        table_name="mytable",
        file_path=out,
        format=ExportFormat.shapefile,
        pg_client=client,
        geom_column="geometry",
    )
    assert _field_types(f"/vsizip/{out}")["cd"] == "float64"
    client.get_integer_column_dtypes.assert_not_called()


def test_gdb_export_keeps_integer_types_and_geometry_name(tmp_path):
    import pyogrio

    client = _make_pg_client(_nullable_int_gdf())
    client.get_integer_column_dtypes.return_value = {"cd": "Int16"}
    out = tmp_path / "out.zip"
    export_geodataset_from_postgres(
        table_name="mytable",
        file_path=out,
        format=ExportFormat.gdb,
        pg_client=client,
        geom_column="geometry",
        keep_integer_types=True,
        geometry_name="Shape",
    )
    gdb = f"/vsizip/{out}/out.gdb"
    assert _field_types(gdb, "mytable")["cd"] == "int16"
    assert pyogrio.read_info(gdb, layer="mytable")["geometry_name"] == "Shape"


def test_export_passes_keep_integer_types_and_geometry_name_for_gdb(tmp_path):
    recipe_path = tmp_path / "recipe.lock.yml"
    recipe_path.write_text(
        """\
name: Test Product
product: test
version: 24Q1
inputs:
  datasets: []
exports:
  output_folder: {output_folder}
  datasets:
  - name: mytable
    format: gdb
    custom:
      keep_integer_types: true
      geometry_name: Shape
""".format(output_folder=str(tmp_path / "output"))
    )
    with patch("dcpy.utils.datastores.write_gdb_zip") as mock_write:
        with patch("dcpy.lifecycle.builds.export._read_filtered_gdf") as mock_read:
            mock_read.return_value = _nullable_int_gdf()
            export(recipe_path, pg_client=MagicMock())
    assert mock_read.call_args.kwargs["keep_integer_types"] is True
    assert mock_write.call_args.kwargs["layer_options"] == {
        "mytable": {"GEOMETRY_NAME": "Shape"}
    }


def test_duckdb_geo_export_keeps_integer_types_and_geometry_name(tmp_path):
    import pyogrio

    client = MagicMock()
    client.read_table_gdf.return_value = _nullable_int_gdf()
    client.get_integer_column_dtypes.return_value = {"cd": "Int16"}
    out = tmp_path / "out.zip"
    duckdb_utils.export_geodataset_from_duckdb(
        table_name="mytable",
        file_path=out,
        format="gdb",
        duckdb_client=client,
        geom_column="geometry",
        keep_integer_types=True,
        geometry_name="Shape",
    )
    gdb = f"/vsizip/{out}/out.gdb"
    assert _field_types(gdb, "mytable")["cd"] == "int16"
    assert pyogrio.read_info(gdb, layer="mytable")["geometry_name"] == "Shape"

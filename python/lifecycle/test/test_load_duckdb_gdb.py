"""GDB layers loaded into DuckDB (curve library and ST_Read paths)."""

from pathlib import Path

import geopandas as gpd
import pytest
from shapely.geometry import LineString

from dcpy.connectors.ingest_datastore import DatasetType
from dcpy.lifecycle import data_loader
from dcpy.lifecycle.builds.models import InputDataset
from dcpy.utils import duckdb as duckdb_utils

PRODUCT_DIR = Path(__file__).resolve().parents[3] / "products" / "cscl"


@pytest.fixture
def gpkg(tmp_path):
    path = tmp_path / "src.gpkg"
    gpd.GeoDataFrame(
        {"OBJECTID": [30, 10, 20], "name": ["c", "a", "b"]},
        geometry=[LineString([(0, 0), (i + 1, 1)]) for i in range(3)],
        crs="EPSG:2263",
    ).to_file(path, layer="lyr", driver="GPKG")
    return path


@pytest.fixture
def client(tmp_path):
    c = duckdb_utils.DuckDBClient(tmp_path / "t.duckdb", "s")
    yield c
    c.close()


def _ds(engine: str) -> InputDataset:
    return InputDataset(
        id="gdb",
        import_as="tbl",
        file_type=DatasetType.geodatabase,
        version="v1",
        load_engine=engine,
        custom={"layer_name": "lyr"},
    )


def test_curves_engine_loads_linear_and_arcs_tables(gpkg, client):
    data_loader.load_dataset_into_duckdb(_ds("curves"), client, gpkg)
    cols = [r[0] for r in client.conn.execute("DESCRIBE s.tbl").fetchall()]
    assert cols[0] == "ogc_fid" and "geom" in cols and "data_library_version" in cols
    assert client.conn.execute("SELECT ogc_fid FROM s.tbl").fetchall() == [
        (1,),
        (2,),
        (3,),
    ]
    arcs_cols = [r[0] for r in client.conn.execute("DESCRIBE s.tbl_arcs").fetchall()]
    assert arcs_cols[0] == "ogc_fid" and "data_library_version" not in arcs_cols


def test_gdal_engine_numbers_ogc_fid_by_objectid(gpkg, client):
    data_loader.load_dataset_into_duckdb(_ds("gdal"), client, gpkg)
    rows = client.conn.execute("SELECT ogc_fid, name FROM s.tbl ORDER BY 1").fetchall()
    assert rows == [(1, "a"), (2, "b"), (3, "c")]
    cols = [r[0].lower() for r in client.conn.execute("DESCRIBE s.tbl").fetchall()]
    assert "objectid" not in cols and "geom" in cols


def test_unknown_gdb_engine_raises(gpkg, client):
    with pytest.raises(Exception, match="Unsupported load_engine"):
        data_loader.load_dataset_into_duckdb(_ds("pandas"), client, gpkg)


def test_gdb_layer_name_required(gpkg, client):
    ds = _ds("gdal")
    ds.custom = {}
    with pytest.raises(Exception, match="layer_name"):
        data_loader.load_dataset_into_duckdb(ds, client, gpkg)


def _merged(path: Path):
    from dcpy.lifecycle.builds.plan import _merge_base_recipe_inputs, recipe_from_yaml

    recipe = recipe_from_yaml(path, vars={})
    _merge_base_recipe_inputs(recipe, path, {})
    return recipe


def test_cscl_recipe_loads_everything_into_duckdb():
    recipe = _merged(PRODUCT_DIR / "recipe.yml")
    assert sum(d.load_engine == "curves" for d in recipe.inputs.datasets) == 11
    for d in recipe.inputs.datasets:
        assert d.destination == "duckdb"
        if d.file_type == "gdb":
            assert d.load_engine in ("curves", "gdal")


def test_base_recipe_without_own_defaults_keeps_base_defaults():
    pluto = PRODUCT_DIR.parent / "pluto"
    minor = _merged(pluto / "recipe-minor.yml")
    base = _merged(pluto / "recipe.yml")
    by_key = {(d.id, d.import_as): d for d in minor.inputs.datasets}
    for d in base.inputs.datasets:
        if (d.id, d.import_as) in by_key and d.version_env_var is None:
            assert by_key[(d.id, d.import_as)].destination == d.destination
            assert by_key[(d.id, d.import_as)].load_engine == d.load_engine


def test_gdal_engine_falls_back_to_curve_library_on_curved_layers(
    gpkg, client, monkeypatch
):
    import duckdb

    def boom(*a, **k):
        raise duckdb.InvalidInputException("Unsupported geometry type in WKB")

    monkeypatch.setattr(client, "load_gdb_layer", boom)
    data_loader.load_dataset_into_duckdb(_ds("gdal"), client, gpkg)
    assert (
        client.get_table_count("tbl") == 3 and client.get_table_count("tbl_arcs") == 0
    )


def test_curves_engine_handles_empty_layer(tmp_path, client):
    gpd.GeoDataFrame(
        {"OBJECTID": [], "name": []}, geometry=[], crs="EPSG:2263"
    ).to_file(tmp_path / "e.gpkg", layer="lyr", driver="GPKG")
    data_loader.load_dataset_into_duckdb(_ds("curves"), client, tmp_path / "e.gpkg")
    assert (
        client.get_table_count("tbl") == 0 and client.get_table_count("tbl_arcs") == 0
    )


def test_gdal_engine_loads_attribute_only_table(tmp_path, client):
    import pandas as pd

    path = tmp_path / "t.gpkg"
    pd.DataFrame({"name": ["a", "b"], "n": pd.array([1, None], dtype="Int64")}).pipe(
        lambda df: gpd.GeoDataFrame(df, geometry=[None, None])
    ).to_file(path, layer="lyr", driver="GPKG")
    ds = _ds("gdal")
    ds.custom = {"layer_name": "lyr"}
    data_loader.load_dataset_into_duckdb(ds, client, path)
    assert client.conn.execute(
        "SELECT ogc_fid, name, n FROM s.tbl ORDER BY 1"
    ).fetchall() == [(1, "a", 1), (2, "b", None)]
    # a nullable integer stays an integer (pandas would make it a float)
    n_type = client.conn.execute(
        "SELECT column_type FROM (DESCRIBE s.tbl) WHERE column_name = 'n'"
    ).fetchone()
    assert n_type is not None and "INT" in n_type[0]


def test_csv_all_varchar_keeps_numeric_looking_text(tmp_path, client):
    path = tmp_path / "t.csv"
    path.write_text("code,n\n007,1\n")
    ds = InputDataset(
        id="c",
        import_as="tbl",
        file_type=DatasetType.csv,
        version="v1",
        custom={"all_varchar": True},
    )
    data_loader.load_dataset_into_duckdb(ds, client, path)
    assert client.conn.execute("SELECT code, n FROM s.tbl").fetchall() == [("007", "1")]


def test_cscl_duckdb_recipe_names_its_duckdb_file():
    from dcpy.lifecycle.builds import config as build_config
    from dcpy.lifecycle.builds.plan import recipe_from_yaml

    recipe = recipe_from_yaml(PRODUCT_DIR / "recipe.yml")
    assert (
        build_config.get_duckdb_path("cscl", "26c", recipe.duckdb_filename).name
        == "cscl.duckdb"
    )
    assert build_config.get_duckdb_path("cscl", "26c").name == "cscl_26c.duckdb"


@pytest.mark.parametrize("engine", ["curves", "gdal"])
def test_column_names_are_lowercased_like_ogr2ogr(gpkg, client, engine):
    data_loader.load_dataset_into_duckdb(_ds(engine), client, gpkg)
    cols = [r[0] for r in client.conn.execute("DESCRIBE s.tbl").fetchall()]
    assert cols == [c.lower() for c in cols] and "name" in cols


def test_zipped_gdb_is_extracted_once(tmp_path, gpkg):
    import zipfile

    # stand-in .gdb directory; extraction doesn't look inside it
    zpath = tmp_path / "x.gdb.zip"
    with zipfile.ZipFile(zpath, "w") as zf:
        zf.write(gpkg, "x.gdb/a")
        zf.writestr("__MACOSX/x.gdb/._a", "")
    gdb = data_loader._unzipped_gdb(zpath)
    assert gdb.name == "x.gdb" and (gdb / "a").exists()
    (gdb / "marker").write_text("")
    assert data_loader._unzipped_gdb(zpath) == gdb
    assert (gdb / "marker").exists(), "second call should reuse the extraction"


def test_load_arrow_keeps_domain_codes(client):
    import pyarrow as pa

    codes = pa.DictionaryArray.from_arrays(
        pa.array([1, None, 0], pa.int16()), pa.array(["Ground", "Elevated"])
    )
    client.load_arrow(pa.table({"level": codes}), "tbl")
    assert client.conn.execute(
        "SELECT level FROM s.tbl ORDER BY ogc_fid"
    ).fetchall() == [
        (1,),
        (None,),
        (0,),
    ]


def test_child_recipe_inherits_exports_and_stage_config(tmp_path):
    (tmp_path / "base.yml").write_text(
        """
name: base
product: p
version: v1
inputs:
  datasets: []
exports:
  output_folder: output
  datasets:
  - name: a
    format: csv
stage_config:
  builds.build:
    commands:
    - name: build
      run: echo hi
"""
    )
    (tmp_path / "child.yml").write_text(
        """
name: child
product: p
version: v1
base_recipe: base.yml
inputs:
  datasets: []
exports:
  zip_name: z
"""
    )
    recipe = _merged(tmp_path / "child.yml")
    assert recipe.exports is not None
    # the child's field is set, the base's are kept
    assert recipe.exports.zip_name == "z"
    assert str(recipe.exports.output_folder) == "output"
    assert [d.name for d in recipe.exports.datasets] == ["a"]
    assert [c.name for c in recipe.stage_config["builds.build"].commands] == ["build"]


def test_parquet_bundle_loads_one_table_per_file(tmp_path, client):
    import zipfile

    import pandas as pd

    gpd.GeoDataFrame(
        {"id": [1]}, geometry=[LineString([(0, 0), (1, 1)])], crs="EPSG:2263"
    ).to_parquet(tmp_path / "fgdb_lion.parquet")
    pd.DataFrame({"dat_column": ["abc"]}).to_parquet(
        tmp_path / "citywide_lion_dat.parquet"
    )
    bundle = tmp_path / "production_outputs.zip"
    with zipfile.ZipFile(bundle, "w") as zf:
        zf.write(tmp_path / "fgdb_lion.parquet", "26c/fgdb_lion.parquet")
        zf.write(tmp_path / "citywide_lion_dat.parquet", "citywide_lion_dat.parquet")
    ds = InputDataset(
        id="dcp_cscl_production_outputs",
        import_as="production_outputs",
        file_type=DatasetType.parquet_bundle,
        version="26c",
    )
    data_loader.load_dataset_into_duckdb(ds, client, bundle)
    tables = client.conn.execute(
        "SELECT table_name FROM information_schema.tables "
        "WHERE table_schema = 'production_outputs' ORDER BY 1"
    ).fetchall()
    assert tables == [("citywide_lion_dat",), ("fgdb_lion",)]
    geom_type = client.conn.execute(
        "SELECT column_type FROM (DESCRIBE production_outputs.fgdb_lion) "
        "WHERE column_name = 'geometry'"
    ).fetchone()
    assert geom_type is not None and geom_type[0].startswith("GEOMETRY")

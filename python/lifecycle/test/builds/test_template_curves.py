"""products/template's curves, end to end on DuckDB: its curved input (a checked-in file
geodatabase of circular arcs, tests/test_data/curves/), loaded with load_engine: curves,
through its curve models, exports.tables and its recipe's package entries for the
template_curves datasets, stamped from its product metadata (in this repo).

Template builds on Postgres; DuckDB stands in for it here, running the same model SQL."""

import re
import shutil
import zipfile
from pathlib import Path

import pyarrow.parquet as pq
import pyogrio
import pytest
import yaml
from pyogrio.raw import read_arrow

from dcpy.connectors.ingest_datastore import DatasetType
from dcpy.geospatial.curves.layer import layer_to_parquet
from dcpy.geospatial.shapefile_metadata import Metadata
from dcpy.lifecycle import data_loader
from dcpy.lifecycle.builds import packaging
from dcpy.lifecycle.builds.export import export
from dcpy.lifecycle.builds.models import InputDataset
from dcpy.utils import duckdb as duckdb_utils

TEMPLATE = Path(__file__).resolve().parents[4] / "products" / "template"
GDB_ZIP = TEMPLATE / "tests" / "test_data" / "curves" / "template_curves.gdb.zip"
CURVE_MODELS = TEMPLATE / "models" / "product" / "curves"
DATASETS = {"template_curves", "template_curves_linear"}
TABLES = {"templatedb_points", "templatedb_curve_lines", "templatedb_curve_polygons"}
SCHEMA = "s"

# What the gdb holds (make_template_curves_gdb.sh): {layer: (features, curved, arcs)}
SOURCE = {"curve_lines": (4, 3, 4), "curve_polygons": (3, 2, 3)}
# ISO WKB geometry types: 5 MultiLineString, 6 MultiPolygon, 11 MultiCurve, 12 MultiSurface
CURVED_TYPES = {
    "curve_lines": {
        "Arc Way": 11,
        "Bend Street": 11,
        "S Curve": 11,
        "Straight Avenue": 5,
    },
    "curve_polygons": {"Rounded Lot": 12, "Circle Plaza": 12, "Square Lot": 6},
}


def _recipe() -> dict:
    return yaml.safe_load((TEMPLATE / "recipe.yml").read_text())


def _names(entry) -> set[str]:
    datasets = entry["dataset"]
    return set(datasets if isinstance(datasets, list) else [datasets])


def _table_name(entry) -> str:
    return entry if isinstance(entry, str) else entry.get("as") or entry["table"]


def _run_model(client, path: Path) -> None:
    """A model's SQL, its config and source() calls resolved to the DuckDB schema."""
    sql = re.sub(r"\{\{\s*config\(.*?\)\s*\}\}", "", path.read_text())
    sql = re.sub(
        r"\{\{\s*source\('tdb_sources',\s*'(\w+)'\)\s*\}\}", rf"{SCHEMA}.\1", sql
    )
    client.conn.execute(f"CREATE TABLE {SCHEMA}.{path.stem} AS {sql}")


@pytest.fixture
def build(tmp_path, monkeypatch):
    """template's curved inputs loaded as its recipe says (on DuckDB), its curve models
    run, and a templatedb of points and polygons; returns the lock file of template's
    recipe, cut down to the curves' tables and package entries."""
    monkeypatch.setenv("BUILD_ENV_ROOT_DIR", str(tmp_path))
    monkeypatch.delenv("BUILD_ENV_OUTPUT_DIR", raising=False)
    recipe = _recipe()

    # the gdb is unzipped beside the zip: copy it out of the repo first
    gdb_zip = tmp_path / "input" / GDB_ZIP.name
    gdb_zip.parent.mkdir()
    shutil.copy(GDB_ZIP, gdb_zip)
    client = duckdb_utils.DuckDBClient(tmp_path / "t.duckdb", SCHEMA)
    inputs = [d for d in recipe["inputs"]["datasets"] if d["name"] == "template_curves"]
    assert [d["load_engine"] for d in inputs] == ["curves", "curves"]
    for entry in inputs:
        ds = InputDataset.model_validate({**entry, "destination": "duckdb"})
        assert ds.file_type == DatasetType.geodatabase
        data_loader.load_dataset_into_duckdb(ds, client, gdb_zip)
    for model in sorted(CURVE_MODELS.glob("*.sql")):
        _run_model(client, model)
    client.conn.execute(
        f"CREATE TABLE {SCHEMA}.templatedb AS SELECT * FROM (VALUES "
        "('Library', 'library', 'MN', NULL, ST_GeomFromText('POINT(987000 210000)')), "
        "('Park', 'green space', 'MN', NULL, "
        "ST_GeomFromText('MULTIPOLYGON(((0 0, 1 0, 1 1, 0 0)))'))"
        ") t (place_name, place_type, borough, bbl, wkb_geometry)"
    )

    exports = recipe["exports"]
    lock = {
        "name": recipe["name"],
        "product": recipe["product"],
        "version": recipe["version"],
        # the curved inputs, on DuckDB: export reads the build from DuckDB, never Postgres
        "inputs": {"datasets": [{**d, "destination": "duckdb"} for d in inputs]},
        "exports": {
            "output_folder": str(tmp_path / "build"),
            "tables": [t for t in exports["tables"] if _table_name(t) in TABLES],
        },
        "package": {
            **recipe["package"],
            "files": [f for f in recipe["package"]["files"] if _names(f) & DATASETS],
        },
    }
    assert {_table_name(t) for t in lock["exports"]["tables"]} == TABLES
    path = tmp_path / "recipe.lock.yml"
    path.write_text(yaml.safe_dump(lock))
    yield path, client
    client.close()


def _gdb_layer_counts(gdb: str, layer: str, tmp: Path) -> tuple[int, int, int]:
    """(features, curved features, arcs) of a gdb layer, read through the curve library."""
    n, stats = layer_to_parquet(
        gdb, layer, tmp / f"{layer}.parquet", tmp / f"{layer}.arcs.parquet"
    )
    return n, stats.curved, stats.arcs


def _geometry_types(path: str, layer: str | None = None) -> dict[str, int]:
    meta, table = read_arrow(path, layer=layer)
    geoms = table.column(meta.get("geometry_name") or "wkb_geometry").to_pylist()
    return {
        name: int.from_bytes(wkb[1:5], "little")
        for name, wkb in zip(table.column("name").to_pylist(), geoms)
    }


def _shp_xml(path: Path) -> Metadata:
    with zipfile.ZipFile(path) as zf:
        [xml] = [n for n in zf.namelist() if n.endswith(".shp.xml")]
        return Metadata.from_xml(zf.read(xml).decode())


def test_source_gdb_has_real_curves(tmp_path):
    gdb = f"/vsizip/{GDB_ZIP}/template_curves.gdb"
    for layer, counts in SOURCE.items():
        assert _gdb_layer_counts(gdb, layer, tmp_path) == counts
        assert _geometry_types(gdb, layer) == CURVED_TYPES[layer]


def test_template_curves_export_and_package(build, tmp_path):
    lock, client = build
    export(lock, duckdb_client=client)
    build_dir = tmp_path / "build"
    for layer, (n, _, arcs) in SOURCE.items():
        name = f"templatedb_{layer}"
        assert pq.read_metadata(build_dir / "parquet" / f"{name}.parquet").num_rows == n
        assert (
            pq.read_metadata(build_dir / "parquet" / f"{name}.arcs.parquet").num_rows
            == arcs
        )

    package_dir = packaging.package(lock, TEMPLATE)
    # a folder per dataset(-variant), stamped files where product metadata puts them
    assert sorted(
        str(p.relative_to(package_dir)) for p in package_dir.rglob("*") if p.is_file()
    ) == [
        "template_curves/attachments/data_dictionary.xlsx",
        "template_curves/dataset_files/template_curves.gdb.zip",
        "template_curves/dataset_files/templatedb_curve_lines.shp.zip",
        "template_curves/packaged_metadata.yml",
        "template_curves_linear/attachments/data_dictionary.xlsx",
        "template_curves_linear/dataset_files/templatedb_curve_lines.shp.zip",
        "template_curves_linear/dataset_files/templatedb_curve_polygons.shp.zip",
        "template_curves_linear/packaged_metadata.yml",
    ]

    # the FGDB: both curved layers re-curved, every arc back, next to template's points
    curves = package_dir / "template_curves"
    gdb = f"/vsizip/{curves / 'dataset_files' / 'template_curves.gdb.zip'}/template_curves.gdb"
    assert [name for name, _ in pyogrio.list_layers(gdb)] == [
        "curve_lines",
        "curve_polygons",
        "templatedb_points",
    ]
    for layer, counts in SOURCE.items():
        assert _geometry_types(gdb, layer) == CURVED_TYPES[layer]
        assert _gdb_layer_counts(gdb, layer, tmp_path) == counts
    assert pyogrio.read_info(gdb, layer="templatedb_points")["features"] == 1

    # each layer documented from its own layer metadata
    titles = {
        "curve_lines": "Template DB Curved Lines",
        "curve_polygons": "Template DB Curved Polygons",
        "templatedb_points": "Template DB Places",
    }
    for layer, title in titles.items():
        xml = pyogrio.read_dataframe(gdb, sql=f"GetLayerMetadata {layer}").iloc[0, 0]
        md = Metadata.from_xml(xml)
        assert md.data_id_info.id_citation.res_title == title
        # fields by their product-metadata names, the layer's own columns only
        attrs = {a.attrlabl.value for a in md.eainfo.detailed.attr}
        if layer == "templatedb_points":
            assert "Place Name" in attrs and "Name" not in attrs
        else:
            assert {"ID", "Name"} <= attrs and "Place Name" not in attrs

    # shapefiles: linear, with their .shp.xml, in each variant they're listed in
    for dataset, name, title, linear in [
        ("template_curves", "curve_lines", "Template DB Curved Lines (linear)", 5),
        (
            "template_curves_linear",
            "curve_lines",
            "Template DB Curved Lines (linear)",
            5,
        ),
        (
            "template_curves_linear",
            "curve_polygons",
            "Template DB Curved Polygons (linear)",
            6,
        ),
    ]:
        shp = package_dir / dataset / "dataset_files" / f"templatedb_{name}.shp.zip"
        types = _geometry_types(f"/vsizip/{shp}")
        assert set(types) == set(CURVED_TYPES[name])
        assert set(types.values()) <= {linear, linear - 3}, (
            types
        )  # (Multi)LineString/Polygon
        assert _shp_xml(shp).data_id_info.id_citation.res_title == title

    # OTI data dictionaries and packaged metadata, per variant
    for dataset in DATASETS:
        with zipfile.ZipFile(
            package_dir / dataset / "attachments" / "data_dictionary.xlsx"
        ) as zf:
            assert "xl/workbook.xml" in zf.namelist()
        md = yaml.safe_load(
            (package_dir / dataset / "packaged_metadata.yml").read_text()
        )
        assert md["id"] == dataset

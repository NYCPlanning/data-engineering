"""exports.tables (dcpy.lifecycle.builds.tables) and the recipe's `package` section, the
build's package stage (dcpy.lifecycle.builds.packaging)."""

import json
import zipfile
from pathlib import Path
from unittest.mock import MagicMock

import pyarrow.parquet as pq
import pyogrio
import pytest
from pyogrio.raw import read_arrow

from dcpy.geospatial.curves import linearize_arc
from dcpy.geospatial.curves.match import ARC_COLUMNS
from dcpy.lifecycle.builds import packaging, tables
from dcpy.lifecycle.builds.export import export
from dcpy.lifecycle.builds.models import (
    BuildExports,
    ExportTable,
    PackageFile,
    PackageSection,
    Recipe,
)
from dcpy.utils import duckdb as duckdb_utils

ARC = [(10.0, 0.0), (7.0710678118654755, 7.0710678118654755), (0.0, 10.0)]

_RECIPE = """
name: t
product: {product}
version: 26C
inputs:
  datasets:
  - name: src
    version: v1
    file_type: csv
    destination: duckdb
    source: edm.recipes.datasets
exports:
  output_folder: {output}
  crs: EPSG:2263
  tables:
{tables}
package:
{package}
"""


def _indent(yaml: str, n: int) -> str:
    return "\n".join(" " * n + line for line in yaml.strip("\n").splitlines())


def _write_recipe(tmp_path: Path, tables_yaml: str, package_yaml: str, product="t"):
    lock = tmp_path / "recipe.lock.yml"
    lock.write_text(
        _RECIPE.format(
            product=product,
            output=tmp_path / "build",
            tables=_indent(tables_yaml, 2),
            package=_indent(package_yaml, 2),
        )
    )
    return lock


@pytest.fixture
def build_env(tmp_path, monkeypatch):
    monkeypatch.setenv("BUILD_ENV_ROOT_DIR", str(tmp_path))
    monkeypatch.delenv("BUILD_ENV_OUTPUT_DIR", raising=False)
    return tmp_path


@pytest.fixture
def client(tmp_path):
    """A build with a spatial table of points and polygons, a plain table, and a curved
    quarter circle with its arcs (as load_engine: curves leaves it)."""
    c = duckdb_utils.DuckDBClient(tmp_path / "t.duckdb", "s")
    c.conn.execute(
        "CREATE TABLE s.places AS SELECT * FROM (VALUES "
        "(2, 'Lib', ST_GeomFromText('POINT(1 2)')), "
        "(1, 'Park', ST_GeomFromText('POLYGON((0 0, 1 0, 1 1, 0 1, 0 0))')), "
        "(3, 'Yard', ST_GeomFromText('MULTIPOLYGON(((5 5, 6 5, 6 6, 5 5)))')), "
        "(4, 'None', NULL)"
        ") t (id, place_name, geom)"
    )
    c.conn.execute(
        "CREATE TABLE s.counts AS SELECT * FROM (VALUES "
        "('BX', 2), ('MN', 10), ('BK', NULL)) t (borough, n)"
    )
    ring = linearize_arc(*ARC) + [(0.0, 0.0), ARC[0]]
    wkt = "MULTIPOLYGON(((" + ", ".join(f"{x!r} {y!r}" for x, y in ring) + ")))"
    c.conn.execute(
        f"CREATE TABLE s.quarter AS SELECT 1 AS id, ST_GeomFromText('{wkt}') AS geom"
    )
    c.conn.execute(
        "CREATE TABLE s.quarter_arcs AS SELECT 7 AS ogc_fid, "
        + ", ".join(
            f"{v!r} AS {c}" for c, v in zip(ARC_COLUMNS, sum(map(list, ARC), []))
        )
    )
    yield c
    c.close()


# --- recipe models


def test_export_table_forms():
    exports = BuildExports.model_validate(
        {"tables": ["a", {"table": "int__b", "as": "b"}]}
    )
    assert [t.name for t in exports.tables] == ["a", "b"]
    # round-trips through a lock file, as written
    assert exports.model_dump(mode="json")["tables"][1]["as"] == "b"
    dumped = BuildExports.model_validate(exports.model_dump(mode="json"))
    assert [t.name for t in dumped.tables] == ["a", "b"]


def test_export_table_names_must_be_unique():
    with pytest.raises(ValueError, match="more than once"):
        BuildExports.model_validate({"tables": ["a", {"table": "x", "as": "a"}]})


def test_package_defaults_and_filenames():
    section = PackageSection.model_validate(
        {
            "defaults": {"zip": True, "layer_options": {"XYSCALE": "1", "A": "a"}},
            "files": [
                {"dataset": "d", "input": "t", "format": "csv"},
                {
                    "dataset": "d",
                    "input": "t",
                    "format": "csv",
                    "zip": False,
                    "filename": "t_plain.csv",
                },  # fmt: skip
                {"dataset": "d", "input": "t", "format": "shapefile"},
                {
                    "dataset": "d",
                    "inputs": ["t", "u"],
                    "format": "fgdb",
                    "layer_options": {"A": "b"},
                },  # fmt: skip
                {
                    "dataset": "d",
                    "input": "dataset_files/x.zip",
                    "format": "copy",
                    "zip": False,
                },  # fmt: skip
            ],
        }
    )
    names = [f.output_filename for f in section.files]
    assert names == ["t.csv.zip", "t_plain.csv", "t.shp.zip", "t.gdb.zip", "x.zip"]
    assert section.files[3].layer_options == {"XYSCALE": "1", "A": "b"}
    assert [layer.layer_name for layer in section.files[3].gdb_layers] == ["t", "u"]
    # defaults applied twice (a lock file re-read) change nothing
    again = PackageSection.model_validate(section.model_dump(mode="json"))
    assert [f.output_filename for f in again.files] == names


@pytest.mark.parametrize(
    "entry, error",
    [
        ({"dataset": "d", "input": "t"}, "one of `format` or `module`"),
        ({"dataset": "d", "input": "t", "format": "csv", "module": "p.py"}, "one of"),
        ({"dataset": "d", "inputs": ["t", "u"], "format": "csv"}, "takes one input"),
        ({"dataset": "d", "input": "t", "format": "dat"}, "needs a `layout`"),
        ({"dataset": "d", "format": "fgdb"}, "needs inputs or layers"),
        ({"dataset": "d", "input": "t", "format": "csv", "layers": ["t"]}, "only one"),
    ],
)
def test_package_entry_validation(entry, error):
    with pytest.raises(ValueError, match=error):
        PackageFile.model_validate(entry)


def test_package_defaults_reject_unknown_keys():
    with pytest.raises(ValueError, match="unknown"):
        PackageSection.model_validate({"defaults": {"format": "csv"}, "files": []})


def test_package_filename_collisions():
    entry = {"dataset": ["a", "b"], "input": "t", "format": "csv"}
    with pytest.raises(ValueError, match=r"\['b/t.csv'\]"):
        PackageSection.model_validate({"files": [entry, {**entry, "dataset": "b"}]})


def _recipe(**kwargs) -> dict:
    return {"name": "t", "product": "t", **kwargs}


def test_recipe_package_inputs_must_be_tables():
    package = {"files": [{"dataset": "d", "input": "nope", "format": "csv"}]}
    with pytest.raises(ValueError, match=r"\['nope'\] aren't in exports.tables"):
        Recipe.model_validate(_recipe(exports={"tables": ["t"]}, package=package))
    # copy and module entries name no table
    Recipe.model_validate(
        _recipe(
            package={
                "files": [
                    {"dataset": "d", "input": "x.csv", "format": "copy"},
                    {"dataset": "d", "module": "package.py"},
                ]
            }
        )
    )


def test_recipe_package_excludes_package_from_parquet():
    with pytest.raises(ValueError, match="package_from_parquet"):
        Recipe.model_validate(
            _recipe(
                exports={"package_from_parquet": True},
                package={"files": []},
            )
        )


# --- exports.tables


def test_export_tables_names_and_arcs(client, tmp_path):
    exports = BuildExports.model_validate(
        {
            "crs": "EPSG:2263",
            "tables": [
                {"table": "places", "order_by": "id"},
                {"table": "counts", "as": "borough_counts", "order_by": "borough"},
                {"table": "quarter", "as": "quarter_circle"},
                {"table": "places", "as": "place_points", "geometry_type": "points"},
            ],
        }
    )
    paths = tables.export_tables(exports, tmp_path / "build", client)
    folder = tmp_path / "build" / "parquet"
    assert sorted(p.name for p in folder.iterdir()) == [
        "borough_counts.parquet",
        "place_points.parquet",
        "places.parquet",
        "quarter_circle.arcs.parquet",
        "quarter_circle.parquet",
    ]
    assert paths == [
        folder / f"{n}.parquet"
        for n in ["places", "borough_counts", "quarter_circle", "place_points"]
    ]

    places = pq.read_table(folder / "places.parquet")
    geo = json.loads(places.schema.metadata[b"geo"])
    assert geo["primary_column"] == "geom"
    # Polygon and MultiPolygon promote to MultiPolygon; points stay; GeoParquet holds both
    assert sorted(geo["columns"]["geom"]["geometry_types"]) == ["MultiPolygon", "Point"]
    assert geo["columns"]["geom"]["crs"]["id"]["code"] == 2263
    assert places.column("id").to_pylist() == [1, 2, 3, 4]

    counts = pq.read_table(folder / "borough_counts.parquet")
    assert b"geo" not in (counts.schema.metadata or {})
    assert counts.column("borough").to_pylist() == ["BK", "BX", "MN"]

    assert pq.read_table(folder / "place_points.parquet").column(
        "place_name"
    ).to_pylist() == ["Lib"]

    arcs = pq.read_table(folder / "quarter_circle.arcs.parquet")
    assert arcs.column_names == list(ARC_COLUMNS)
    assert arcs.num_rows == 1


def test_export_tables_explicit_arcs(client, tmp_path):
    client.conn.execute("CREATE TABLE s.more_arcs AS SELECT * FROM s.quarter_arcs")
    exports = BuildExports.model_validate(
        {
            "crs": "EPSG:2263",
            "tables": [{"table": "places", "arcs": ["quarter_arcs", "more_arcs"]}],
        }
    )
    tables.export_tables(exports, tmp_path, client)
    assert pq.read_table(tmp_path / "parquet" / "places.arcs.parquet").num_rows == 2


class FakeEngine:
    """An Engine with its own dialect: tables.py builds its SQL from relation and
    cast_double, and leaves reading and writing to the engine."""

    schema = "fake"

    def __init__(self, geometry=None, tables=(), gdf=None):
        self.geometry = geometry or {}
        self.tables = set(tables)
        self.gdf = gdf
        self.queries: list[str] = []
        self.reads: list[tuple[str, str, str | None]] = []

    def relation(self, name):
        return f"<{name}>"

    def table_exists(self, name):
        return name in self.tables

    def geometry_columns(self, table):
        return self.geometry.get(table, [])

    def read_geodataframe(self, query, geom_column, crs=None):
        self.reads.append((query, geom_column, crs))
        return self.gdf

    def query_to_parquet(self, query, path):
        import pandas as pd

        self.queries.append(query)
        pd.DataFrame({"q": [query]}).to_parquet(path)

    def cast_double(self, expr):
        return f"dbl({expr})"


def test_export_tables_through_an_engine(tmp_path):
    """tables.py works against any Engine: plain tables and arcs through its SQL, spatial
    tables through its GeoDataFrame, with geometry filtering and multi promotion its own."""
    import geopandas as gpd
    from shapely import MultiPolygon, Point, Polygon

    from dcpy.utils.engines import Engine

    square = Polygon([(0, 0), (1, 0), (1, 1)])
    engine = FakeEngine(
        geometry={"places": ["geom"]},
        tables={"counts_arcs"},
        gdf=gpd.GeoDataFrame(
            {"id": [1, 2, 3]},
            geometry=[square, MultiPolygon([square]), Point(0, 0)],
        ),
    )
    assert isinstance(engine, Engine)
    exports = BuildExports.model_validate(
        {
            "crs": "EPSG:2263",
            "tables": [
                {"table": "counts", "order_by": "n"},
                {"table": "places", "geometry_type": "polygons"},
            ],
        }
    )
    tables.export_tables(exports, tmp_path, engine)
    assert engine.queries[0] == "SELECT * FROM <counts> ORDER BY n"
    assert "dbl(x0) AS x0" in engine.queries[1]
    assert "FROM <counts_arcs>" in engine.queries[1]
    assert engine.reads == [("SELECT * FROM <places>", "geom", "EPSG:2263")]
    places = gpd.read_parquet(tmp_path / "parquet" / "places.parquet")
    assert list(places.geom_type) == ["MultiPolygon", "MultiPolygon"]
    assert (tmp_path / "parquet" / "counts.arcs.parquet").exists()
    assert not (tmp_path / "parquet" / "places.arcs.parquet").exists()


def test_export_tables_needs_one_geometry_column(tmp_path):
    engine = FakeEngine(geometry={"t": ["a", "b"]})
    exports = BuildExports.model_validate({"tables": ["t"]})
    with pytest.raises(ValueError, match="set its geom_column"):
        tables.export_tables(exports, tmp_path, engine)


def test_export_writes_tables_outside_the_zip(client, tmp_path, build_env):
    """export() writes exports.tables beside the other exports; output.zip leaves them
    out (they're the package stage's input)."""
    lock = tmp_path / "recipe.lock.yml"
    lock.write_text(
        f"""
name: t
product: t
version: v1
inputs:
  datasets:
  - name: src
    version: v1
    file_type: csv
    destination: duckdb
    source: edm.recipes.datasets
exports:
  output_folder: {tmp_path / "build"}
  zip_name: output
  tables: [counts]
  datasets:
  - name: counts
    format: csv
"""
    )
    out = export(lock, duckdb_client=client)
    assert out is not None
    assert (out / "parquet" / "counts.parquet").exists()
    with zipfile.ZipFile(out / "output.zip") as zf:
        names = zf.namelist()
    assert "dataset_files/counts.csv" in names
    assert not [n for n in names if n.startswith("parquet")]


# --- the package stage


def _export_and_package(lock: Path, client, product_path: Path | None = None) -> Path:
    export(lock, duckdb_client=client)
    return packaging.package(lock, product_path or lock.parent)


def _no_metadata(monkeypatch):
    monkeypatch.setattr(packaging._Metadata, "org", lambda self: None)


def test_package_formats(client, tmp_path, build_env, monkeypatch):
    """Each format, from the build's parquet, into each dataset's folder."""
    _no_metadata(monkeypatch)
    (tmp_path / "layout.csv").write_text(
        "field_name,field_length,justify_and_fill,blank_if_none\n"
        "borough,3,LJSF,FALSE\nn,4,RJZF,TRUE\n"
    )
    (tmp_path / "build").mkdir()
    (tmp_path / "build" / "notes.txt").write_text("as exported")
    lock = _write_recipe(
        tmp_path,
        """
- {table: places, order_by: id}
- {table: places, as: place_points, geometry_type: points}
- {table: counts, order_by: borough}
""",
        """
defaults:
  crs: EPSG:2263
files:
- {dataset: places, input: places, format: parquet}
- {dataset: places, input: places, format: csv}
- {dataset: places, input: place_points, format: shapefile, filename: points.zip}
- {dataset: [places, counts], input: counts, format: csv, zip: true}
- {dataset: counts, input: counts, format: dat, layout: layout.csv, eof_marker: true}
- {dataset: counts, input: notes.txt, format: copy, attachment: true}
""",
    )
    package_dir = _export_and_package(lock, client)
    assert package_dir == tmp_path / "package"
    files = sorted(
        str(p.relative_to(package_dir)) for p in package_dir.rglob("*") if p.is_file()
    )
    assert files == [
        "counts/attachments/notes.txt",
        "counts/dataset_files/counts.csv.zip",
        "counts/dataset_files/counts.dat",
        "places/dataset_files/counts.csv.zip",
        "places/dataset_files/places.csv",
        "places/dataset_files/places.parquet",
        "places/dataset_files/points.zip",
    ]
    places = package_dir / "places" / "dataset_files"
    # parquet: as exported
    assert (places / "places.parquet").read_bytes() == (
        tmp_path / "build" / "parquet" / "places.parquet"
    ).read_bytes()
    # csv: geometry as WKT
    csv = (places / "places.csv").read_text().splitlines()
    assert csv[0] == '"id","place_name","geom"'
    assert csv[1] == '1,"Park","MULTIPOLYGON (((0 0, 1 0, 1 1, 0 1, 0 0)))"'
    assert csv[4] == '4,"None",'
    # zipped: the file under its own name
    with zipfile.ZipFile(places / "counts.csv.zip") as zf:
        assert zf.namelist() == ["counts.csv"]
    # shapefile, named by its filename
    points = pyogrio.read_dataframe(f"/vsizip/{places / 'points.zip'}/points.shp")
    assert points["place_name"].tolist() == ["Lib"]
    assert points.crs.to_epsg() == 2263
    # dat: fixed width, CRLF, DOS EOF
    dat = (package_dir / "counts" / "dataset_files" / "counts.dat").read_bytes()
    assert dat == b"BK     \r\nBX 0002\r\nMN 0010\r\n\x1a"
    assert (package_dir / "counts" / "attachments" / "notes.txt").read_text() == (
        "as exported"
    )
    # nothing matched product metadata: no packaged metadata
    assert not list(package_dir.rglob("packaged_metadata.yml"))


def test_package_shapefile_encoding(client, tmp_path, build_env, monkeypatch):
    """Shapefile text is UTF-8 (with a .cpg) unless an entry asks for ASCII, which
    refuses anything else."""
    _no_metadata(monkeypatch)
    client.conn.execute(
        "CREATE TABLE s.gardens AS SELECT 'Jardín' AS name, "
        "ST_GeomFromText('POINT(1 2)') AS geom"
    )
    lock = _write_recipe(
        tmp_path,
        "- gardens",
        "files:\n- {dataset: d, input: gardens, format: shapefile}",
    )
    package_dir = _export_and_package(lock, client)
    shp = package_dir / "d" / "dataset_files" / "gardens.shp.zip"
    with zipfile.ZipFile(shp) as zf:
        assert "gardens.cpg" in zf.namelist()
    assert pyogrio.read_dataframe(f"/vsizip/{shp}/gardens.shp")["name"][0] == "Jardín"

    lock = _write_recipe(
        tmp_path,
        "- gardens",
        "files:\n- {dataset: d, input: gardens, format: shapefile, encoding: ascii}",
    )
    with pytest.raises(ValueError, match="non-ASCII"):
        packaging.package(lock, tmp_path)


def test_package_fgdb_many_to_one_recurved(client, tmp_path, build_env, monkeypatch):
    """An FGDB of several layers, renamed, one re-curved from its arcs; the same table
    linearized for a shapefile."""
    _no_metadata(monkeypatch)
    lock = _write_recipe(
        tmp_path,
        """
- {table: quarter, as: quarter_circle}
- {table: places, as: place_points, geometry_type: points}
- counts
""",
        """
defaults:
  layer_options: {XYSCALE: "10000"}
files:
- dataset: things
  format: fgdb
  filename: things.gdb.zip
  layers:
  - {input: quarter_circle, name: quarter}
  - place_points
  - counts
- {dataset: things, input: quarter_circle, format: shapefile}
""",
    )
    package_dir = _export_and_package(lock, client)
    files = package_dir / "things" / "dataset_files"
    gdb = f"/vsizip/{files / 'things.gdb.zip'}/things.gdb"
    assert [name for name, _ in pyogrio.list_layers(gdb)] == [
        "quarter",
        "place_points",
        "counts",
    ]
    _, quarter = read_arrow(gdb, layer="quarter")
    wkb = quarter.column(quarter.num_columns - 1)[0].as_py()
    assert int.from_bytes(wkb[1:5], "little") == 12  # MultiSurface: re-curved
    assert pyogrio.read_info(gdb, layer="counts")["geometry_type"] is None
    _, shp = read_arrow(f"/vsizip/{files / 'quarter_circle.shp.zip'}")
    wkb = shp.column(shp.num_columns - 1)[0].as_py()
    assert int.from_bytes(wkb[1:5], "little") in (3, 6)  # (Multi)Polygon: linear


def test_package_module(client, tmp_path, build_env, monkeypatch):
    """A module entry calls the product's function once per dataset it names."""
    _no_metadata(monkeypatch)
    (tmp_path / "package.py").write_text(
        "from dcpy.lifecycle.builds import tables\n"
        "def summarize(inputs, output, entry):\n"
        "    import pyarrow.parquet as pq\n"
        "    n = pq.read_metadata(tables.parquet_path(inputs, entry.input)).num_rows\n"
        "    path = output / 'attachments' / entry.custom['name']\n"
        "    path.parent.mkdir(parents=True, exist_ok=True)\n"
        "    path.write_text(f'{output.name}: {n}')\n"
    )
    lock = _write_recipe(
        tmp_path,
        "- counts",
        """
files:
- dataset: [a, b]
  module: package.py:summarize
  input: counts
  custom: {name: summary.txt}
""",
    )
    package_dir = _export_and_package(lock, client, tmp_path)
    assert (package_dir / "a" / "attachments" / "summary.txt").read_text() == "a: 3"
    assert (package_dir / "b" / "attachments" / "summary.txt").read_text() == "b: 3"


def test_package_stamps_from_product_metadata(client, tmp_path, build_env):
    """template's product metadata (in this repo): a file matched by filename is stamped
    (the shapefile's .shp.xml), a metadata file goes to attachments/, the dataset gets its
    OTI data dictionary and packaged_metadata.yml. A dataset product metadata doesn't
    list is packaged unstamped."""
    from dcpy.geospatial.shapefile_metadata import Metadata

    client.conn.execute(
        "CREATE TABLE s.templatedb AS SELECT 'Lib' AS place_name, 'library' AS "
        "place_type, ST_GeomFromText('POINT(1 2)') AS wkb_geometry"
    )
    (tmp_path / "build").mkdir()
    (tmp_path / "build" / "source_data_versions.csv").write_text("a,b\n")
    lock = _write_recipe(
        tmp_path,
        "- {table: templatedb, as: templatedb_points}",
        """
files:
- {dataset: [template, other], input: templatedb_points, format: shapefile,
   filename: templatedb_points.shp.zip}
- {dataset: template, input: source_data_versions.csv, format: copy}
""",
        product="template",
    )
    package_dir = _export_and_package(lock, client)
    template = package_dir / "template"
    assert sorted(
        str(p.relative_to(template)) for p in template.rglob("*") if p.is_file()
    ) == [
        "attachments/data_dictionary.xlsx",
        "attachments/source_data_versions.csv",
        "dataset_files/templatedb_points.shp.zip",
        "packaged_metadata.yml",
    ]
    with zipfile.ZipFile(
        template / "dataset_files" / "templatedb_points.shp.zip"
    ) as zf:
        xml = zf.read("templatedb_points.shp.xml").decode()
    md = Metadata.from_xml(xml)
    assert md.data_id_info.id_citation.res_title == "Template DB"
    attrs = {a.attrlabl.value: a for a in md.eainfo.detailed.attr}
    assert "place_name" in attrs and "place_type" in attrs

    other = package_dir / "other"
    assert sorted(
        str(p.relative_to(other)) for p in other.rglob("*") if p.is_file()
    ) == ["dataset_files/templatedb_points.shp.zip"]
    with zipfile.ZipFile(other / "dataset_files" / "templatedb_points.shp.zip") as zf:
        assert "templatedb_points.shp.xml" not in zf.namelist()


def test_package_stamps_fgdb_layers(client, tmp_path, build_env, monkeypatch):
    """Each layer of a matched FGDB gets Esri documentation from its layer's metadata."""
    from dcpy.geospatial.shapefile_metadata import Metadata
    from dcpy.product_metadata.models.metadata.product import (
        Dataset,
        DatasetAttributes,
        DatasetColumn,
    )

    dataset_md = MagicMock()
    gdb_file = MagicMock()
    gdb_file.file.id = "things_gdb"
    gdb_file.file.filename = "things.gdb.zip"
    gdb_file.file.is_metadata = False
    dataset_md.files = [gdb_file]
    dataset_md.calculate_layer_dataset_metadata.return_value = Dataset(
        attributes=DatasetAttributes(
            display_name="Counts", description="d", each_row_is_a="Borough"
        ),
        columns=[
            DatasetColumn(id="borough", name="borough", data_type="text"),
            DatasetColumn(id="n", name="n", data_type="integer"),
        ],
    )
    org_md = MagicMock()
    org_md.esri_system_fields.table = []
    monkeypatch.setattr(packaging._Metadata, "org", lambda self: org_md)
    monkeypatch.setattr(packaging._Metadata, "dataset", lambda self, d: dataset_md)
    monkeypatch.setattr(packaging, "write_dataset_metadata", lambda *a: None)
    lock = _write_recipe(
        tmp_path,
        "- counts",
        "files:\n- {dataset: d, inputs: [counts], format: fgdb, filename: things.gdb.zip}",
    )
    package_dir = _export_and_package(lock, client)
    dataset_md.calculate_layer_dataset_metadata.assert_called_once_with(
        file_id="things_gdb", layer="counts"
    )
    gdb = f"/vsizip/{package_dir / 'd' / 'dataset_files' / 'things.gdb.zip'}/things.gdb"
    xml = pyogrio.read_dataframe(gdb, sql="GetLayerMetadata counts").iloc[0, 0]
    md = Metadata.from_xml(xml)
    assert md.data_id_info.id_citation.res_title == "Counts"
    assert [a.attrlabl.value for a in md.eainfo.detailed.attr] == ["borough", "n"]


def test_package_stage_dispatch(tmp_path, monkeypatch):
    """package_stage: a `package` section, else parquet-first packaging, else nothing."""
    calls = []
    monkeypatch.setattr(packaging, "package", lambda *a: calls.append("package"))
    monkeypatch.setattr(
        packaging.export, "package", lambda *a: calls.append("export.package")
    )
    lock = tmp_path / "recipe.lock.yml"
    for recipe, expected in [
        ({"package": {"files": []}}, ["package"]),
        ({"exports": {"package_from_parquet": True}}, ["export.package"]),
        ({"exports": {"datasets": []}}, []),
    ]:
        calls.clear()
        import yaml

        lock.write_text(yaml.dump(_recipe(version="v1", **recipe)))
        packaging.package_stage(lock)
        assert calls == expected


def test_export_table_model_default_name():
    assert ExportTable.model_validate("x").name == "x"

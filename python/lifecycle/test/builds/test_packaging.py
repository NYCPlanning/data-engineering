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
        (
            {
                "dataset": "d",
                "input": "t",
                "format": "csv",
                "zip": True,
                "archive": "a.zip",
            },
            "only one of `zip` and `archive`",
        ),
        ({"dataset": "d", "input": "t", "format": "csv", "archive": "a"}, "a .zip"),
        ({"dataset": "d", "format": "fgdb"}, "needs inputs or layers"),
        ({"dataset": "d", "input": "t", "format": "csv", "layers": ["t"]}, "only one"),
        (
            {"dataset": "d", "input": "f/", "format": "copy", "filename": "x"},
            "folder or glob copy takes no",
        ),
        (
            {"dataset": "d", "input": "*.csv", "format": "copy", "file_id": "x"},
            "folder or glob copy takes no",
        ),
        ({"dataset": "d", "input": "t.csv", "format": "copy", "folder": "f"}, "only a"),
        ({"dataset": "d", "input": "../t.csv", "format": "copy"}, "must be relative"),
        (
            {"dataset": "d", "input": "f/", "format": "copy", "folder": "/abs"},
            "must be relative",
        ),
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
        self.typed: list[tuple[str, str | None, str | None]] = []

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

    def query_to_typed_parquet(self, query, path, *, geom_column=None, crs=None):
        self.typed.append((query, geom_column, crs))
        return 0

    def cast_double(self, expr):
        return f"dbl({expr})"

    def _unused(self, *args, **kwargs):
        raise NotImplementedError("tables.py doesn't use it")

    # the rest of Engine
    execute_query = query_to_df = clear_schema = read_table_df = read_table_gdf = (
        _unused
    )
    export_to_csv = export_to_parquet = create_table_from_csv = _unused
    get_integer_column_dtypes = _unused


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


def test_export_tables_keep_types(tmp_path):
    """keep_types streams through the engine's typed export, with the entry's columns."""
    engine = FakeEngine(geometry={"lots": ["geom"]})
    exports = BuildExports.model_validate(
        {
            "crs": "EPSG:2263",
            "tables": [
                {"table": "lots", "keep_types": True},
                {
                    "table": "lots",
                    "as": "subset",
                    "columns": ["bbl::bigint AS bbl", "council"],
                    "where": "bbl IS NOT NULL",
                    "keep_types": True,
                },
            ],
        }
    )
    tables.export_tables(exports, tmp_path, engine)
    assert engine.typed == [
        ("SELECT * FROM <lots>", "geom", "EPSG:2263"),
        (
            "SELECT bbl::bigint AS bbl, council FROM <lots> WHERE bbl IS NOT NULL",
            None,
            "EPSG:2263",
        ),
    ]
    assert engine.reads == []


def test_keep_types_takes_no_geometry_type():
    with pytest.raises(ValueError, match="keep_types"):
        ExportTable.model_validate(
            {"table": "t", "keep_types": True, "geometry_type": "points"}
        )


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
    out = export(lock, engine=client)
    assert out is not None
    assert (out / "parquet" / "counts.parquet").exists()
    with zipfile.ZipFile(out / "output.zip") as zf:
        names = zf.namelist()
    assert "dataset_files/counts.csv" in names
    assert not [n for n in names if n.startswith("parquet")]


# --- the package stage


def _export_and_package(lock: Path, client, product_path: Path | None = None) -> Path:
    export(lock, engine=client)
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
    # csv: geometry as WKT, values quoted only when they need it
    csv = (places / "places.csv").read_text().splitlines()
    assert csv[0] == "id,place_name,geom"
    assert csv[1] == '1,Park,"MULTIPOLYGON (((0 0, 1 0, 1 1, 0 1, 0 0)))"'
    assert csv[4] == "4,None,"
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
    """package_stage: a `package` section, else nothing."""
    calls = []
    monkeypatch.setattr(packaging, "package", lambda *a: calls.append("package"))
    lock = tmp_path / "recipe.lock.yml"
    for recipe, expected in [
        ({"package": {"files": []}}, ["package"]),
        ({"exports": {"datasets": []}}, []),
    ]:
        calls.clear()
        import yaml

        lock.write_text(yaml.dump(_recipe(version="v1", **recipe)))
        packaging.package_stage(lock)
        assert calls == expected


def test_export_table_model_default_name():
    assert ExportTable.model_validate("x").name == "x"


# --- options CSCL's packaging needs: rows by table, text files as written, one zip of
# many files, shapefile zip folders, FGDBs of many datasets' layers


def test_export_table_where(client, tmp_path):
    exports = BuildExports.model_validate(
        {
            "tables": [
                {"table": "counts", "as": "bx", "where": "borough = 'BX'"},
                {
                    "table": "counts",
                    "as": "rest",
                    "where": "borough <> 'BX'",
                    "order_by": "borough DESC",
                },  # fmt: skip
            ]
        }
    )
    tables.export_tables(exports, tmp_path, client)
    assert pq.read_table(tables.parquet_path(tmp_path, "bx")).to_pylist() == [
        {"borough": "BX", "n": 2}
    ]
    assert pq.read_table(tables.parquet_path(tmp_path, "rest")).column(
        "borough"
    ).to_pylist() == ["MN", "BK"]


def test_package_text_options(client, tmp_path, build_env, monkeypatch):
    """csv: no header, CRLF; dat without a layout: its one column's lines, as they are."""
    _no_metadata(monkeypatch)
    client.conn.execute(
        "CREATE TABLE s.lines AS SELECT * FROM (VALUES "
        "(1, 'A  1'), (2, 'it''s, \"quoted\"'), (3, NULL)) t (i, dat_column)"
    )
    client.conn.execute("CREATE VIEW s.lines_text AS SELECT dat_column FROM s.lines")
    lock = _write_recipe(
        tmp_path,
        """
- {table: counts, order_by: borough}
- {table: lines_text, order_by: dat_column NULLS LAST}
- {table: lines, as: two_columns}
""",
        """
files:
- {dataset: d, input: counts, format: csv, header: false, line_endings: crlf}
- {dataset: d, input: counts, format: csv, filename: counts_lf.csv}
- {dataset: d, input: lines_text, format: dat}
- {dataset: d, input: lines_text, format: dat, filename: lf.dat, line_endings: lf}
""",
    )
    package_dir = _export_and_package(lock, client)
    files = package_dir / "d" / "dataset_files"
    assert (files / "counts.csv").read_bytes() == b"BK,\r\nBX,2\r\nMN,10\r\n"
    assert (files / "counts_lf.csv").read_bytes() == b"borough,n\nBK,\nBX,2\nMN,10\n"
    assert (files / "lines_text.dat").read_bytes() == (
        b'A  1\r\nit\'s, "quoted"\r\n\r\n'
    )
    assert (files / "lf.dat").read_bytes() == b'A  1\nit\'s, "quoted"\n\n'

    entry = PackageFile.model_validate(
        {"dataset": "d", "input": "two_columns", "format": "dat"}
    )
    with pytest.raises(ValueError, match="needs one column"):
        packaging.write_entry(
            entry, "d", tmp_path / "build", package_dir, tmp_path, MagicMock()
        )


def test_package_archive(client, tmp_path, build_env, monkeypatch):
    """Entries naming one archive are written into that zip, under their filenames."""
    _no_metadata(monkeypatch)
    (tmp_path / "layout.csv").write_text(
        "field_name,field_length,justify_and_fill,blank_if_none\n"
        "borough,3,LJSF,FALSE\nn,4,RJZF,TRUE\n"
    )
    lock = _write_recipe(
        tmp_path,
        "- {table: counts, order_by: borough}",
        """
files:
- {dataset: d, archive: text.zip, input: counts, format: csv, filename: Counts.csv}
- {dataset: d, archive: text.zip, input: counts, format: dat, layout: layout.csv,
   filename: Counts.txt}
- {dataset: d, input: counts, format: csv}
""",
    )
    package_dir = _export_and_package(lock, client)
    files = package_dir / "d" / "dataset_files"
    assert sorted(p.name for p in files.iterdir()) == ["counts.csv", "text.zip"]
    with zipfile.ZipFile(files / "text.zip") as zf:
        assert zf.namelist() == ["Counts.csv", "Counts.txt"]
        assert zf.read("Counts.csv") == (files / "counts.csv").read_bytes()
        assert zf.read("Counts.txt") == b"BK     \r\nBX 0002\r\nMN 0010\r\n"


def test_package_archive_collisions():
    entry = {"dataset": "d", "input": "t", "format": "csv"}
    with pytest.raises(ValueError, match="more than once"):
        PackageSection.model_validate(
            {"files": [{**entry, "archive": "a.zip"}, {**entry, "archive": "a.zip"}]}
        )
    with pytest.raises(ValueError, match="more than once"):
        PackageSection.model_validate(
            {"files": [{**entry, "archive": "t.csv.zip"}, {**entry, "zip": True}]}
        )
    # one file in two archives, or in an archive and loose: fine
    PackageSection.model_validate(
        {
            "files": [
                {**entry, "archive": "a.zip"},
                {**entry, "archive": "b.zip"},
                entry,
            ]
        }
    )


def test_package_shapefile_zip_folder(client, tmp_path, build_env, monkeypatch):
    _no_metadata(monkeypatch)
    lock = _write_recipe(
        tmp_path,
        "- {table: places, as: place_points, geometry_type: points}",
        """
files:
- {dataset: d, input: place_points, format: shapefile, filename: pts.zip,
   zip_folder: pts_26c, encoding: ascii}
""",
    )
    package_dir = _export_and_package(lock, client)
    with zipfile.ZipFile(package_dir / "d" / "dataset_files" / "pts.zip") as zf:
        assert sorted(zf.namelist()) == [
            "pts_26c/pts.dbf",
            "pts_26c/pts.prj",
            "pts_26c/pts.shp",
            "pts_26c/pts.shx",
        ]


def test_package_fgdb_layers_stamped_from_their_own_datasets(
    client, tmp_path, build_env, monkeypatch
):
    """A layer naming metadata_dataset is stamped from that product-metadata dataset's
    file (the entry's file_id), whatever dataset the FGDB is packaged in; an empty layer
    takes the geometry_type it's given. QA checks exactly the stamped layers."""
    from dcpy.lifecycle.builds import qa
    from dcpy.product_metadata.models.metadata.product import (
        Dataset,
        DatasetAttributes,
        DatasetColumn,
    )

    def dataset_md(title: str, columns: list[str]):
        md = MagicMock()
        md.files = []
        gdb_file = MagicMock()
        gdb_file.file.id = "things_gdb"
        md.get_file_and_overrides.return_value = gdb_file
        md.calculate_layer_dataset_metadata.return_value = Dataset(
            attributes=DatasetAttributes(
                display_name=title, description="d", each_row_is_a="x"
            ),
            columns=[DatasetColumn(id=c, name=c, data_type="text") for c in columns],
        )
        return md

    by_dataset = {
        "counts_md": dataset_md("Counts", ["borough", "n"]),
        "empty_md": dataset_md("Empty", ["id"]),
    }
    org_md = MagicMock()
    org_md.esri_system_fields.table = []
    org_md.esri_system_fields.feature_class = []
    monkeypatch.setattr(packaging._Metadata, "org", lambda self: org_md)
    monkeypatch.setattr(
        packaging._Metadata, "dataset", lambda self, d: by_dataset.get(d)
    )
    monkeypatch.setattr(packaging, "write_dataset_metadata", lambda *a: None)
    client.conn.execute(
        "CREATE TABLE s.empty AS SELECT id, geom FROM s.places WHERE false"
    )
    lock = _write_recipe(
        tmp_path,
        "- counts\n- {table: empty, geometry_type: polygons}\n- {table: places, as: pts, geometry_type: points}",
        """
files:
- dataset: all
  format: fgdb
  filename: things.gdb.zip
  file_id: things_gdb
  layers:
  - {input: counts, metadata_dataset: counts_md}
  - {input: empty, metadata_dataset: empty_md, geometry_type: MultiPolygon}
  - pts
""",
    )
    package_dir = _export_and_package(lock, client)
    by_dataset["counts_md"].get_file_and_overrides.assert_called_with("things_gdb")
    gdb = (
        f"/vsizip/{package_dir / 'all' / 'dataset_files' / 'things.gdb.zip'}/things.gdb"
    )
    assert pyogrio.list_layers(gdb).tolist() == [
        ["counts", None],
        ["empty", "MultiPolygon"],
        ["pts", "Point"],
    ]
    titles = {}
    for layer in ("counts", "empty", "pts"):
        xml = pyogrio.read_dataframe(gdb, sql=f"GetLayerMetadata {layer}").iloc[0, 0]
        titles[layer] = xml and _metadata_title(xml)
    # pts names no metadata dataset, and "all" has none: unstamped
    assert titles == {"counts": "Counts", "empty": "Empty", "pts": ""}

    recipe = packaging.plan.recipe_from_yaml(lock)
    assert packaging.stamped_layers(recipe, package_dir) == [
        (package_dir / "all" / "dataset_files" / "things.gdb.zip", "counts"),
        (package_dir / "all" / "dataset_files" / "things.gdb.zip", "empty"),
    ]
    assert qa.gdb_metadata_drift(recipe) == []


def _metadata_title(xml: str) -> str | None:
    from dcpy.geospatial.shapefile_metadata import Metadata

    return Metadata.from_xml(xml).data_id_info.id_citation.res_title


def test_package_shapefile_fgdb_field_names_documented(
    client, tmp_path, build_env, monkeypatch
):
    """field_names: fgdb names fields as ArcGIS exports an FGDB layer (SHAPE_Length as
    Shape_Leng, last); a column whose own name product metadata doesn't know is
    documented by its field's name."""
    from dcpy.product_metadata.models.metadata.product import (
        Dataset,
        DatasetAttributes,
        DatasetColumn,
    )

    shp_file = MagicMock()
    shp_file.file.id = "shapefile"
    shp_file.file.filename = "lens.zip"
    shp_file.file.is_metadata = False
    dataset_md = MagicMock()
    dataset_md.files = [shp_file]
    dataset_md.calculate_file_dataset_metadata.return_value = Dataset(
        attributes=DatasetAttributes(
            display_name="Lens", description="d", each_row_is_a="x"
        ),
        columns=[
            DatasetColumn(id="borough", name="borough", data_type="text"),
            DatasetColumn(id="shape_leng", name="Shape_Leng", data_type="number"),
        ],
    )
    org_md = MagicMock()
    org_md.esri_system_fields.shapefile = []
    monkeypatch.setattr(packaging._Metadata, "org", lambda self: org_md)
    monkeypatch.setattr(packaging._Metadata, "dataset", lambda self, d: dataset_md)
    monkeypatch.setattr(packaging, "write_dataset_metadata", lambda *a: None)
    client.conn.execute(
        "CREATE TABLE s.lens AS SELECT 2.5 AS \"SHAPE_Length\", 'BX' AS borough, "
        "ST_GeomFromText('LINESTRING(0 0, 1 1)') AS geom"
    )
    lock = _write_recipe(
        tmp_path,
        "- lens",
        "files:\n- {dataset: d, input: lens, format: shapefile, filename: lens.zip, "
        "field_names: fgdb}",
    )
    package_dir = _export_and_package(lock, client)
    shp = package_dir / "d" / "dataset_files" / "lens.zip"
    assert list(pyogrio.read_info(f"/vsizip/{shp}/lens.shp")["fields"]) == [
        "borough",
        "Shape_Leng",
    ]
    with zipfile.ZipFile(shp) as zf:
        xml = zf.read("lens.shp.xml").decode()
    from dcpy.geospatial.shapefile_metadata import Metadata

    attrs = [a.attrlabl.value for a in Metadata.from_xml(xml).eainfo.detailed.attr]
    assert attrs == ["borough", "Shape_Leng"]


def test_package_copy_folder_and_glob(client, tmp_path, build_env, monkeypatch):
    """A copy of a folder (input ending in /) or a glob: every file, keeping its path
    below the folder (or the glob's last folder without wildcards), optionally under a
    subfolder. Nothing matching raises."""
    _no_metadata(monkeypatch)
    build = tmp_path / "build"
    for path in ["cats/a.csv", "cats/sub/b.csv", "cats/sub/c.txt", "site/conf.json"]:
        (build / path).parent.mkdir(parents=True, exist_ok=True)
        (build / path).write_text(path)
    lock = _write_recipe(
        tmp_path,
        "- counts",
        """
files:
- {dataset: cats, input: cats/, format: copy}
- {dataset: csvs, input: "cats/**/*.csv", format: copy, folder: tables}
- {dataset: site, input: site/, format: copy, attachment: true}
""",
    )
    package_dir = _export_and_package(lock, client)
    files = sorted(
        str(p.relative_to(package_dir)) for p in package_dir.rglob("*") if p.is_file()
    )
    assert files == [
        "cats/dataset_files/a.csv",
        "cats/dataset_files/sub/b.csv",
        "cats/dataset_files/sub/c.txt",
        "csvs/dataset_files/tables/a.csv",
        "csvs/dataset_files/tables/sub/b.csv",
        "site/attachments/conf.json",
    ]
    assert (
        package_dir / "cats/dataset_files/sub/b.csv"
    ).read_text() == "cats/sub/b.csv"

    assert packaging.copy_sources(build, "cats/*.csv") == [
        (build / "cats/a.csv", Path("a.csv"))
    ]
    with pytest.raises(FileNotFoundError, match="No files"):
        packaging.copy_sources(build, "cats/*.parquet")
    with pytest.raises(FileNotFoundError, match="no folder"):
        packaging.copy_sources(build, "dogs/")


def test_package_copy_of_a_folder_needs_a_slash(
    client, tmp_path, build_env, monkeypatch
):
    _no_metadata(monkeypatch)
    (tmp_path / "build" / "cats").mkdir(parents=True)
    lock = _write_recipe(
        tmp_path, "- counts", "files:\n- {dataset: cats, input: cats, format: copy}"
    )
    with pytest.raises(IsADirectoryError, match="cats/"):
        _export_and_package(lock, client)


def test_package_records_matched_files_for_distribute(client, tmp_path, build_env):
    """A file matched to product metadata under a name of its own (template's
    primary_csv, templatedb.csv in product metadata) is recorded in
    packaged_metadata.yml, and distribute finds it there by file_id."""
    import yaml

    from dcpy.lifecycle import package_layout, product_metadata
    from dcpy.lifecycle.distribute import storage

    client.conn.execute(
        "CREATE TABLE s.templatedb AS SELECT 'Lib' AS place_name, 'library' AS "
        "place_type, ST_GeomFromText('POINT(1 2)') AS wkb_geometry"
    )
    (tmp_path / "build").mkdir()
    (tmp_path / "build" / "source_data_versions.csv").write_text("a,b\n")
    lock = _write_recipe(
        tmp_path,
        "- templatedb",
        """
files:
- {dataset: template, input: templatedb, format: csv, file_id: primary_csv,
   filename: "templatedb_{{ version }}.csv"}
- {dataset: template, input: source_data_versions.csv, format: copy}
""",
        product="template",
    )
    package_dir = _export_and_package(lock, client)
    template = package_dir / "template"
    assert (template / "dataset_files" / "templatedb_26C.csv").is_file()
    packaged = yaml.safe_load((template / "packaged_metadata.yml").read_text())
    assert packaged["custom"]["package_files"] == {
        "primary_csv": "dataset_files/templatedb_26C.csv",
        "source_data_versions.csv": "attachments/source_data_versions.csv",
        "oti_data_dictionary": "attachments/data_dictionary.xlsx",
    }

    dataset_md = product_metadata.load().product("template").dataset("template")
    csv = dataset_md.get_file_and_overrides("primary_csv").file
    assert package_layout.file_path(template, csv) == (
        template / "dataset_files" / "templatedb_26C.csv"
    )
    # a storage destination reads it from there, and writes it under its own name
    files = storage.package_files(dataset_md, "stack_blob", template)
    assert {f.name: f.source for f in files} == {
        "templatedb.csv": template / "dataset_files" / "templatedb_26C.csv",
        "source_data_versions.csv": template
        / "attachments"
        / "source_data_versions.csv",
    }
    # a package that records nothing (made from BYTES): by product metadata's filename
    (template / "packaged_metadata.yml").unlink()
    assert package_layout.file_path(template, csv) == (
        template / "dataset_files" / "templatedb.csv"
    )


def test_archive_entry_not_matched_by_name(tmp_path):
    """A file written into an archive stays there, even when its name is a
    product-metadata file's that is packaged as an attachment."""
    from types import SimpleNamespace

    import pandas as pd

    (tmp_path / "build" / "parquet").mkdir(parents=True)
    pd.DataFrame({"bbl": ["1"]}).to_parquet(
        tmp_path / "build" / "parquet" / "removed.parquet"
    )
    readme = SimpleNamespace(
        file=SimpleNamespace(id="removed", filename="removed.csv", is_metadata=True)
    )
    metadata = MagicMock()
    metadata.dataset.return_value = SimpleNamespace(files=[readme])
    entry = PackageFile.model_validate(
        {
            "dataset": "changes",
            "input": "removed",
            "format": "csv",
            "archive": "changes.zip",
        }
    )
    target = packaging.write_entry(
        entry, "changes", tmp_path / "build", tmp_path / "package", tmp_path, metadata
    )
    assert target == tmp_path / "package" / "changes" / "dataset_files" / "changes.zip"
    with zipfile.ZipFile(target) as zf:
        assert zf.namelist() == ["removed.csv"]


def test_csv_geometry_as_ewkb(tmp_path):
    """geometry_text: ewkb writes geometry as Postgres prints it: hex EWKB, with SRID."""
    import geopandas as gpd
    from shapely import Point

    gpd.GeoDataFrame({"id": [1]}, geometry=[Point(1, 2)], crs="EPSG:4326").to_parquet(
        tmp_path / "p.parquet"
    )
    packaging._to_csv(tmp_path / "p.parquet", tmp_path / "p.csv", geometry_text="ewkb")
    # SELECT 'SRID=4326;POINT(1 2)'::geometry
    assert (tmp_path / "p.csv").read_text() == (
        "id,geometry\n1,0101000020E6100000000000000000F03F0000000000000040\n"
    )

"""
Compare dev and prod GDB layers for structure and data parity - covers every
fgdb entry in recipe.yml's package section (LION gdb, district gdb, any future ones).

Run from the products/cscl directory:
    python poc_validation/compare_gdb.py

The GDBs, their layers and the version are resolved from recipe.yml. By default:
    dev:  each layer's parquet, <BUILD_DIR>/parquet/<input>.parquet (exports.tables):
          what the package stage writes into the FGDB
    prod: edm-private/cscl_etl/<version>/<filename>  (fetched to <QA_DIR>/prod/)

Both sides are linear, by the same code: our parquet holds the build's linear geometry,
and prod's layers are read through dcpy.geospatial.curves as the build reads its sources
(and build_prod_snapshot.py prod's layers), so a geometry difference is a real one
rather than two linearizers disagreeing. Shape_Length / Shape_Area come from the gdb_*
models (computed from the dev geometry for a table without them), compared within
dcpy.geospatial.gdb.compare's float tolerance, and our parquet's values are read as the
FGDB stores them (see _as_fgdb).

For local iteration without S3 access, pass a local prod copy with --prod
(e.g. --prod ../../.task-pipeline/nyclion_26a.zip).

Each layer's row identity for the keyed row-level diff comes from
seeds/lion_outputs.csv's key_columns column, not from guessing at comparison
time - see _load_declared_keys and that column's doc in seeds.yml for why.
Add an entry there (verified against a real build) for any layer that logs a
"no declared key" warning.

By default, NULL and whitespace-only strings compare as equal (prod's FileGDB
export stores "no value" as blank/spaces for many text fields where we store
a real NULL - see dcpy.geospatial.gdb.compare.stringify's docstring). Whether
we should adopt that convention ourselves is undecided, so this is a default,
not a fact - pass --strict-nulls to compare them as distinct instead. This
only affects attribute values, never row identity: a layer's key columns are
always compared exactly (see dcpy.geospatial.gdb.compare.composite_key).

Only geometry-derived measures (Shape_Length/Shape_Area, matched
case-insensitively - see
dcpy.geospatial.gdb.compare.DEFAULT_GEOMETRY_DERIVED_FLOAT_COLUMNS) get the
recompute-noise float tolerance - every other float column, including
ordinary numeric attributes, is compared exactly.

The comparison logic and its report formatting both live in
dcpy.geospatial.gdb (compare.py / report.py) - this script only supplies
CSCL's own inputs (declared keys, known/expected diffs) and CLI/S3 wiring.

Report-only: writes two CSVs per gdb (per-column summary and per-row flagged-feature
identifiers) to <QA_DIR>/validation_output/, and logs a report. It never fails the
build on a data mismatch.

<QA_DIR>/validation_output/<name>_comparison.csv - one row per (layer, column): null
rates, nunique, and the layer-level row counts/note. Says THAT a layer has N rows
modified/dev-only/prod-only.

<QA_DIR>/validation_output/<name>_flagged_rows.csv - one row per flagged FEATURE (not
column): layer, status (only_in_dev/only_in_prod/modified), key_columns, key. Says
WHICH rows those were, so a flagged layer can be chased down by key directly (e.g.
SELECT ... WHERE "BoroCD" = '...') instead of re-deriving the affected rows by hand.
Only written when at least one layer in this gdb actually has
a declared/guessed key - a keyless layer's diffs only ever show up as the aggregate
counts in the per-column CSV. Can be large for a layer with many real diffs - that's
the point, it's meant to enumerate exactly what's flagged, not summarize it.
"""

import csv
import tempfile
import zipfile
from pathlib import Path

import exports
import geopandas as gpd
import pandas as pd
import typer
from paths import parquet_dir, prod_files_dir, validation_dir
from pyogrio import read_dataframe

from dcpy.geospatial.curves.layer import layer_to_parquet
from dcpy.geospatial.gdb import compare as gdb_compare
from dcpy.geospatial.gdb import fgdb
from dcpy.geospatial.gdb import report as gdb_report
from dcpy.geospatial.gdb.write import layer_geometry_type
from dcpy.lifecycle.builds import plan
from dcpy.utils import s3
from dcpy.utils.logging import logger

OUTPUT_DIR = validation_dir()
LION_OUTPUTS_SEED_PATH = Path("seeds/lion_outputs.csv")
PROD_BUCKET = "edm-private"

# Layers with a known, already-understood structural diff - the layer note gets a
# "KNOWN: " prefix instead of reading like a fresh problem every run.
KNOWN_STRUCTURAL_DIFFS = {
    # Prod's nyura carries a stale copy of nybid's schema; both are empty, so the
    # structural diff on this layer is expected. See models/product/districts/gdb_nyura.sql.
    # Root cause confirmed via FileGDB item metadata: nyura and nybid share the same frozen
    # 2009-10-20 CopyFeatures batch (Windows XP/ArcGIS 9.3 era).
    "nyura",
}

# Columns hardcoded to a NULL placeholder in a gdb_<layer>.sql model (unimplemented
# fields, not bugs) - excluded from a layer's flagged-column count/list so it reflects
# genuinely unexplained gaps, not fields already known to be unimplemented. Still shown
# per-column in the CSV with a "KNOWN:" note rather than silently dropped.
KNOWN_NULL_COLUMNS: dict[str, set[str]] = {
    # Fields still hardcoded to a NULL placeholder in gdb_lion.sql, and why:
    # - SplitSchl: per ETL spec, an unused one-digit filler in Geosupport LION - blank
    #   in prod 100% of the time (confirmed against production_outputs.fgdb_lion), so
    #   this isn't a gap, just a field with no real content to derive.
    # - FromLeft/ToLeft/FromRight/ToRight: real prod data contradicts a literal reading
    #   of the spec's zero-out rule - needs dedicated investigation (see gdb_lion.sql).
    # See models/product/lion/gdb/gdb_lion.sql for the NULL::text/NULL::int literals.
    "lion": {
        "SplitSchl",
        "FromLeft",
        "ToLeft",
        "FromRight",
        "ToRight",
    },
}

# Columns padded differently on the two sides, stripped of leading/trailing
# whitespace on both sides at comparison time. Needed wherever the column is part
# of the layer's key (composite_key compares keys exactly), and applied to the
# rest of the same field family so key and value comparison agree.
#
# lion:
# - Join_ID: the ETL spec (~line 5006) mandates a 15-char string, non-SAF form
#   ending in two literal spaces. Prod's lion layer drops that padding (its
#   distribution tool strips it) while its altnames layer keeps it; gdb_lion.sql
#   does the same by default and keeps the padding with the dbt var
#   pad_lion_join_id on (CSCL-LION-10), so it's stripped here for that setting.
# - LLo_Hyphen/LHi_Hyphen/RLo_Hyphen/RHi_Hyphen: prod right-justifies house
#   numbers to the 7-byte field width (" 64-099"); ours are unpadded. LLo/RLo are
#   part of the lion key (see lion_outputs.csv).
PADDED_COLUMNS: dict[str, set[str]] = {
    "lion": {"Join_ID", "LLo_Hyphen", "LHi_Hyphen", "RLo_Hyphen", "RHi_Hyphen"},
}

app = typer.Typer(add_completion=False)


def _load_declared_keys(seed_path: Path) -> dict[str, list[str]]:
    """layer name -> declared key columns, from lion_outputs.csv's key_columns
    column (gdb rows only, pipe-separated).

    Keys are declared, not inferred at comparison time - see that column's doc
    in seeds.yml for why: a column that happens to be unique in today's data
    (e.g. SHAPE_Length) isn't a real identity, and auto-detection would pick a
    different key on a different run with no warning. Add a row here (and
    verify it against a real build) for any layer this doesn't cover yet -
    dcpy.geospatial.gdb.compare.guess_key_columns is only a stopgap for that gap,
    not a substitute.
    """
    if not seed_path.exists():
        return {}
    declared: dict[str, list[str]] = {}
    with seed_path.open(newline="") as f:
        for row in csv.DictReader(f):
            if row.get("type") != "layer" or not row.get("key_columns"):
                continue
            declared[row["filename"]] = row["key_columns"].split("|")
    return declared


def _as_fgdb(df: pd.DataFrame) -> pd.DataFrame:
    """Our parquet's values as its FGDB layer stores them: decimals are doubles there."""
    import decimal

    for col in df.columns:
        if df[col].dtype == object and any(
            isinstance(v, decimal.Decimal) for v in df[col].head(100)
        ):
            df[col] = df[col].astype("float64")
    return df


def _geometry_last(gdf: gpd.GeoDataFrame) -> gpd.GeoDataFrame:
    if gdf.geometry.name != "geometry":
        gdf = gdf.rename_geometry("geometry")
    return gdf[[c for c in gdf.columns if c != "geometry"] + ["geometry"]]


def _read_dev(path: Path) -> pd.DataFrame:
    """A layer's parquet as its FGDB layer reads back: geometry as `geometry` (last),
    after the Shape_Length / Shape_Area OpenFileGDB adds to line and polygon layers."""
    geometry_type = layer_geometry_type(path)
    if geometry_type is None:
        return _as_fgdb(pd.read_parquet(path))
    gdf = _as_fgdb(gpd.read_parquet(path))
    # the gdb_* models carry them (SHAPE_Length, SHAPE_Area): only a table without
    # them gets the FGDB's own
    have = {c.lower() for c in gdf.columns}
    if "shape_length" not in have and (
        "LineString" in geometry_type or "Polygon" in geometry_type
    ):
        gdf["Shape_Length"] = gdf.geometry.length
    if "shape_area" not in have and "Polygon" in geometry_type:
        gdf["Shape_Area"] = gdf.geometry.area
    return _geometry_last(gdf)


def _read_prod(gdb: Path, layer: str, geometry_type: str | None) -> pd.DataFrame:
    """A prod FGDB layer, linearized by dcpy.geospatial.curves (as the build's sources
    are) for a feature class."""
    if geometry_type is None:
        return read_dataframe(gdb, layer=layer, read_geometry=False)
    with tempfile.TemporaryDirectory() as tmp:
        linear = Path(tmp) / f"{layer}.parquet"
        n, _ = layer_to_parquet(gdb, layer, linear, Path(tmp) / "arcs.parquet")
        if not n:  # no GeoParquet is written for an empty layer
            return _geometry_last(read_dataframe(gdb, layer=layer))
        gdf = gpd.read_parquet(linear).drop(columns="ogc_fid")
    return _geometry_last(gdf)


def _extracted_gdb(zip_path: Path, folder: Path) -> Path:
    """GDAL reads a GDB inside a zip far slower than an extracted one: extract first."""
    with zipfile.ZipFile(zip_path) as zf:
        zf.extractall(folder)
    gdbs = [
        p for p in folder.rglob("*.gdb") if p.is_dir() and "__MACOSX" not in p.parts
    ]
    assert len(gdbs) == 1, f"expected one .gdb in {zip_path}, found {gdbs}"
    return gdbs[0]


def _compare_layers(
    dev_layers: dict[str, Path],
    prod_path: Path,
    report_name: str,
    polygon_layers: set[str],
    declared_keys: dict[str, list[str]],
    blank_as_null: bool = True,
) -> None:
    """Compare each dev layer (its parquet) with prod's FGDB layer of the same name."""
    with tempfile.TemporaryDirectory() as tmp:
        _compare(
            dev_layers,
            _extracted_gdb(prod_path, Path(tmp))
            if prod_path.suffix == ".zip"
            else prod_path,
            report_name,
            polygon_layers,
            declared_keys,
            blank_as_null,
        )


def _compare(
    dev_layers: dict[str, Path],
    prod_gdb: Path,
    report_name: str,
    polygon_layers: set[str],
    declared_keys: dict[str, list[str]],
    blank_as_null: bool,
) -> None:
    report = gdb_report.GdbComparisonReport()
    report.log_settings(blank_as_null)

    prod_types = fgdb.layer_geometry_types(prod_gdb)
    report.log_layer_structure(
        {layer: layer_geometry_type(path) for layer, path in dev_layers.items()},
        prod_types,
    )

    for layer in report.common_layers:
        dev_gdf = _read_dev(dev_layers[layer])
        prod_gdf = _read_prod(prod_gdb, layer, prod_types[layer])

        # Match columns case-insensitively before comparing - FileGDB/ArcGIS
        # export tooling isn't consistent about the casing of its own built-in
        # fields (Shape_Area vs SHAPE_Area has shown up across releases), and
        # compare_layer's exact-name structure_diff would otherwise drop a
        # column from every row/column-level comparison whenever the two
        # sides disagree on case, silently hiding a real content difference
        # behind what reads like a missing/extra-column note. Harmonize
        # prod's spelling to dev's for every case-insensitive match so
        # compare_layer (which assumes identical column names) never sees
        # the mismatch.
        col_match = gdb_compare.match_columns(dev_gdf.columns, prod_gdf.columns)
        if col_match.case_mismatches:
            prod_gdf = prod_gdf.rename(
                columns=dict((p, d) for d, p in col_match.case_mismatches)
            )

        # See PADDED_COLUMNS. Stripped here, at comparison time, so both the
        # row-identity key and attribute-value comparison tolerate it - a plain
        # blank_as_null pass wouldn't, since composite_key deliberately ignores
        # blank_as_null for key columns, and these values aren't blank, just
        # padded.
        for col in PADDED_COLUMNS.get(layer, set()):
            if col in dev_gdf.columns:
                dev_gdf[col] = dev_gdf[col].str.strip()
            if col in prod_gdf.columns:
                prod_gdf[col] = prod_gdf[col].str.strip()

        result = gdb_compare.compare_layer(
            dev_gdf,
            prod_gdf,
            declared_key=declared_keys.get(layer),
            is_polygon=layer in polygon_layers,
            blank_as_null=blank_as_null,
        )

        if result.declared_key_rejected:
            logger.warning(
                f"declared key {result.declared_key_rejected} for layer {layer} "
                "isn't in this build's columns - guessing instead. Update "
                "lion_outputs.csv's key_columns."
            )
        elif result.key_was_guessed:
            logger.warning(
                f"no declared key for layer {layer} in lion_outputs.csv - guessing "
                "one for this run only. Add a key_columns entry once you've "
                "verified one against real data."
            )

        # KNOWN_NULL_COLUMNS is CSCL's own annotation, not something
        # compare_layer/report can know about - overlaid here on its generic
        # stats before the report ever sees them.
        for s in result.column_stats:
            if s.all_null_in_dev and s.column in KNOWN_NULL_COLUMNS.get(layer, set()):
                s.note = "KNOWN: unimplemented (hardcoded null)"

        report.add_layer(
            layer,
            result,
            len(dev_gdf),
            len(prod_gdf),
            known=layer in KNOWN_STRUCTURAL_DIFFS,
        )

    # A layer present on only one side (e.g. a layer prod stopped shipping
    # entirely) has nothing to column/row-compare against - report it
    # explicitly instead of silently skipping it. Skipping it isn't neutral:
    # a caller merging this report's CSV into a broader summary (see
    # build_diffs_report.py's load_gdb_layer_stats) would find no row for
    # the layer at all and read that as "zero known diffs" rather than
    # "entirely missing" (see CSCL-DISTRICTS: nyzip, frozen since 2009 in
    # prod, dropped from prod's 26C release outright - this used to report
    # a "Gap" of 0 instead of the real, maximal discrepancy).
    for layer in report.only_in_dev_layers:
        dev_gdf = _read_dev(dev_layers[layer])
        report.add_missing_layer(layer, dev_row_count=len(dev_gdf), prod_row_count=0)
    for layer in report.only_in_prod_layers:
        prod_gdf = read_dataframe(prod_gdb, layer=layer, read_geometry=False)
        report.add_missing_layer(layer, dev_row_count=0, prod_row_count=len(prod_gdf))

    report.log_summary()

    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    out_csv = OUTPUT_DIR / f"{report_name}_comparison.csv"
    rows = report.rows()
    if rows:
        with out_csv.open("w", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
            writer.writeheader()
            writer.writerows(rows)
        logger.info(f"Per-column CSV written to {out_csv}")

    # Per-column CSV above says THAT a layer has N rows modified/dev-only/
    # prod-only; this says WHICH ones, so a flagged layer can be chased down
    # directly instead of re-deriving the affected keys by hand.
    # One row per flagged feature, not per column - can be
    # large for a layer with many real diffs (that's the point: it's meant to
    # enumerate exactly what's flagged, not summarize it).
    flagged_rows = report.flagged_rows()
    if flagged_rows:
        out_flagged_csv = OUTPUT_DIR / f"{report_name}_flagged_rows.csv"
        with out_flagged_csv.open("w", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=list(flagged_rows[0].keys()))
            writer.writeheader()
            writer.writerows(flagged_rows)
        logger.info(f"{len(flagged_rows):,} flagged rows written to {out_flagged_csv}")


@app.command()
def run(
    recipe_path: Path = typer.Option(
        Path("recipe.yml"), "--recipe", "-r", help="Recipe to resolve gdb exports from"
    ),
    prod_version: str | None = typer.Option(
        None,
        "--prod-version",
        "-v",
        help="Prod CSCL version under edm-private/cscl_etl/. Defaults to recipe version.",
    ),
    dev: Path | None = typer.Option(
        None,
        "--dev",
        "-d",
        help="Folder of the build's parquet. Default: <BUILD_DIR>/parquet.",
    ),
    prod: Path | None = typer.Option(
        None,
        "--prod",
        "-p",
        help="Local prod GDB zip. If omitted, fetched from S3 instead.",
    ),
    treat_blank_as_null: bool = typer.Option(
        True,
        "--treat-blank-as-null/--strict-nulls",
        help=(
            "Treat NULL and whitespace-only strings as equivalent (default). "
            "Prod's FileGDB export stores 'no value' as blank/spaces where we "
            "store a real NULL - it's undecided whether we should adopt that "
            "convention, so pass --strict-nulls to compare them as distinct "
            "and see whether it would actually change anything."
        ),
    ),
) -> None:
    """Compare dev vs prod GDB layers for each FGDB in the recipe's package section."""
    recipe = plan.recipe_from_yaml(recipe_path)
    layers = exports.gdb_layers(recipe_path)
    if not layers:
        logger.info("No FGDBs in the recipe's package section; nothing to compare.")
        return

    polygon_layers = {lyr.layer for lyr in layers if lyr.geometry_type == "polygons"}
    declared_keys = _load_declared_keys(LION_OUTPUTS_SEED_PATH)
    tables = dev or parquet_dir()

    version = prod_version or recipe.version
    for filename in sorted({lyr.filename for lyr in layers}):
        dev_layers = {
            lyr.layer: tables / f"{lyr.input}.parquet"
            for lyr in layers
            if lyr.filename == filename
        }
        if prod is not None:
            prod_path = prod
        else:
            prod_path = prod_files_dir() / filename
            prod_path.parent.mkdir(parents=True, exist_ok=True)
            key = f"cscl_etl/{version}/{filename}"
            logger.info(f"Fetching prod GDB s3://{PROD_BUCKET}/{key}")
            s3.download_file(PROD_BUCKET, key, prod_path)

        logger.info(f"dev:  {tables.resolve()} ({len(dev_layers)} layers)")
        logger.info(f"prod: {prod_path.resolve()}")
        _compare_layers(
            dev_layers,
            prod_path,
            Path(filename).name.split(".")[0],
            polygon_layers,
            declared_keys,
            treat_blank_as_null,
        )


if __name__ == "__main__":
    app()

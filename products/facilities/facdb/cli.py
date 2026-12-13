import concurrent.futures
import csv
import importlib
import shlex
import shutil
import subprocess
import zipfile
from pathlib import Path

import typer

from dcpy.utils import postgres
from facdb import (
    BUILD_ENGINE,
    BUILD_NAME,
    CACHE_PATH,
    PRODUCT_PATH,
    SQL_PATH,
)

from .utility.metadata import dump_metadata
from .utility.prepare import read_datasets_yml

if not CACHE_PATH.exists():
    CACHE_PATH.mkdir()

app = typer.Typer(add_completion=False)


def _autocomplete_dataset_name(incomplete: str) -> list:
    pipelines = importlib.import_module("facdb.pipelines")
    completion = []
    for name in dir(pipelines):
        if name.startswith(incomplete):
            completion.append(name)
    return completion


_CSV_EXPORTS = [
    ("facdb_export_csv", "facilities"),
    ("qc_operator", "qa/operator"),
    ("qc_oversight", "qa/oversight"),
    ("qc_classification", "qa/classification"),
    ("qc_captype", "qa/captype"),
    ("qc_mapped", "qa/mapped"),
    ("qc_diff", "qa/diff"),
    ("qc_recordcounts", "qa/recordcounts"),
    ("qc_subgrpbins", "qa/subgrpbins"),
    ("corrections_not_applied", "qa/corrections_not_applied"),
    ("review_corrections", "review/corrections"),
]


def _export_csv(
    pg: postgres.PostgresClient, table: str, filename: str, output_dir: Path
) -> None:
    pg.export_to_csv(table, output_dir / f"{filename}.csv")


def _export_shp(pg: postgres.PostgresClient, output_dir: Path) -> None:
    shp_dir = output_dir / "facilities_shp"
    shp_dir.mkdir(exist_ok=True)
    subprocess.check_call(
        [
            "ogr2ogr",
            "-progress",
            "-f",
            "ESRI Shapefile",
            str(shp_dir / "facilities.shp"),
            f"PG:{BUILD_ENGINE}",
            f"{pg.schema}.facdb_export_shp",
            "-nlt",
            "POINT",
            "-t_srs",
            "EPSG:2263",
        ]
    )
    with zipfile.ZipFile(
        output_dir / "facilities.shp.zip", "w", zipfile.ZIP_DEFLATED, compresslevel=9
    ) as zf:
        for f in shp_dir.iterdir():
            zf.write(f, f.name)
    shutil.rmtree(shp_dir)


def _export_fgdb(pg: postgres.PostgresClient, output_dir: Path) -> None:
    gdb_outer = output_dir / "facilities_fgdb"
    gdb_outer.mkdir(exist_ok=True)
    gdb_path = gdb_outer / "facilities.gdb"
    subprocess.check_call(
        [
            "ogr2ogr",
            "-progress",
            "-f",
            "OpenFileGDB",
            str(gdb_path),
            f"PG:{BUILD_ENGINE}",
            f"{pg.schema}.facdb_export",
            "-mapFieldType",
            "Integer64=Real",
            "-lco",
            "GEOMETRY_NAME=Shape",
            "-nln",
            "facdb",
            "-nlt",
            "POINT",
            "-t_srs",
            "EPSG:2263",
        ]
    )
    with zipfile.ZipFile(
        output_dir / "facilities.gdb.zip", "w", zipfile.ZIP_DEFLATED
    ) as zf:
        for f in gdb_path.rglob("*"):
            zf.write(f, f.relative_to(gdb_outer))
    shutil.rmtree(gdb_outer)


def _dbt(args: list[str]) -> None:
    cmd = [
        "dbt",
        *args,
        "--warn-error-options",
        '{"error": ["NoNodesForSelectionCriteria"]}',
    ]
    typer.echo(typer.style(f"$ {shlex.join(cmd)}", fg=typer.colors.CYAN))
    subprocess.check_call(cmd, cwd=PRODUCT_PATH)


@app.command("init")
def _cli_init():
    """
    Initialize empty facdb_base table and create procedures and functions
    """
    postgres.execute_file_via_shell(BUILD_ENGINE, SQL_PATH / "_create_facdb_base.sql")
    postgres.execute_file_via_shell(
        BUILD_ENGINE, SQL_PATH / "_create_reference_tables.sql"
    )
    postgres.execute_file_via_shell(BUILD_ENGINE, SQL_PATH / "_procedures.sql")
    _dbt(["deps"])
    _dbt(
        [
            "build",
            "--select",
            "config.materialized:seed",
            "--indirect-selection=cautious",
            "--full-refresh",
        ]
    )


@app.command("build")
def _cli_build():
    """
    Building facdb based on facdb_base
    """
    postgres.execute_file_via_shell(BUILD_ENGINE, SQL_PATH / "_create_facdb_geom.sql")
    postgres.execute_file_via_shell(
        BUILD_ENGINE, SQL_PATH / "_create_facdb_address.sql"
    )
    postgres.execute_file_via_shell(
        BUILD_ENGINE, SQL_PATH / "_create_facdb_spatial.sql"
    )
    postgres.execute_file_via_shell(BUILD_ENGINE, SQL_PATH / "_create_facdb_boro.sql")
    _dbt(["run", "--select", "facdb_classification facdb_agency"])
    postgres.execute_file_via_shell(
        BUILD_ENGINE,
        SQL_PATH / "_create_facdb.sql",
        build_schema=BUILD_NAME,
    )
    postgres.execute_file_via_shell(BUILD_ENGINE, SQL_PATH / "_deduplication.sql")
    postgres.execute_file_via_shell(BUILD_ENGINE, SQL_PATH / "_create_rectype.sql")
    postgres.execute_file_via_shell(BUILD_ENGINE, SQL_PATH / "_create_fcs.sql")


@app.command("qaqc")
def _cli_qaqc():
    """
    Running QAQC commands
    """
    postgres.execute_file_via_shell(BUILD_ENGINE, SQL_PATH / "_qaqc.sql")


@app.command("run_pipelines")
def _cli_run_pipelines(
    name: str = typer.Option(
        None,
        "--name",
        "-n",
        help="Name of the dataset",
        autocompletion=_autocomplete_dataset_name,
    ),
):
    """ """
    datasets = read_datasets_yml()
    dataset_names = [d["name"] for d in datasets]

    target_names = [name] if name else dataset_names
    if name and name not in dataset_names:
        typer.echo(
            typer.style(
                f"ERROR: dataset name {name} not found in datasets yml",
                fg=typer.colors.RED,
            )
        )
        raise typer.Exit(code=1)

    for dataset_name in target_names:
        dataset = next((d for d in datasets if d["name"] == dataset_name), None)
        scripts = dataset.get("scripts", []) if dataset is not None else []

        for script in scripts:
            postgres.execute_file_via_shell(
                BUILD_ENGINE, SQL_PATH / "pipelines" / script
            )

        typer.echo(typer.style(f"SUCCESS: {dataset_name}", fg=typer.colors.GREEN))
    dump_metadata()


@app.command("reformat_facdb")
def _cli_reformat_facdb():
    """Update columns and data types in facdb table."""
    postgres.execute_file_via_shell(
        BUILD_ENGINE,
        SQL_PATH / "_reformat_facdb.sql",
        build_schema=BUILD_NAME,
    )


_CORRECTION_COLUMNS = ["uid", "field", "old_value", "new_value", "note"]
_MANUAL_CORRECTIONS = Path(__file__).parent / "data" / "manual_corrections.csv"


def import_corrections(review: list[dict], current: list[dict]) -> list[dict]:
    """Turn a reviewed corrections file into the rows of manual_corrections.csv.

    The reviewed file replaces the current rows, so a deleted row drops its correction.
    Rows keep the current file's order, with new rows after them, so the diff shows
    only what the reviewer changed. Rows the reviewer left blank are dropped.
    """
    missing = [c for c in _CORRECTION_COLUMNS if c not in (review[0] if review else {})]
    if missing:
        raise ValueError(f"The reviewed file has no {', '.join(missing)} column")

    rows: dict[tuple[str, str], dict] = {}
    for row in review:
        kept = {c: row[c] or "" for c in _CORRECTION_COLUMNS}
        untouched = (
            not kept["new_value"] and not kept["note"] and kept["field"] != "remove"
        )
        if untouched:
            continue
        key = (kept["uid"], kept["field"])
        if key in rows:
            raise ValueError(
                f"The reviewed file has more than one {key[1]} row for {key[0]}"
            )
        rows[key] = kept

    order = [(r["uid"], r["field"]) for r in current]
    ordered = [rows.pop(key) for key in order if key in rows]
    return ordered + list(rows.values())


@app.command("import_corrections")
def _cli_import_corrections(
    review_file: Path = typer.Argument(..., help="A reviewed review/corrections.csv"),
):
    """Replace manual_corrections.csv with a reviewed corrections file."""
    with open(review_file, newline="", encoding="utf-8-sig") as f:
        review = list(csv.DictReader(f))
    with open(_MANUAL_CORRECTIONS, newline="", encoding="utf-8") as f:
        current = list(csv.DictReader(f))

    rows = import_corrections(review, current)

    with open(_MANUAL_CORRECTIONS, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=_CORRECTION_COLUMNS, lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)
    typer.echo(f"Wrote {len(rows)} corrections to {_MANUAL_CORRECTIONS}")


@app.command("export")
def _cli_export():
    """Export facdb tables and geospatial files to the output directory."""
    output_dir = Path("output")
    for folder in ["qa", "review"]:
        (output_dir / folder).mkdir(parents=True, exist_ok=True)

    shutil.copy("facdb/metadata.yml", output_dir / "metadata.yml")
    shutil.copy("build_metadata.json", output_dir / "build_metadata.json")
    shutil.copy("source_data_versions.csv", output_dir / "source_data_versions.csv")

    pg = postgres.PostgresClient()

    with concurrent.futures.ThreadPoolExecutor(max_workers=5) as executor:
        futures = [
            executor.submit(_export_csv, pg, table, filename, output_dir)
            for table, filename in _CSV_EXPORTS
        ]
        futures.append(executor.submit(_export_shp, pg, output_dir))
        futures.append(executor.submit(_export_fgdb, pg, output_dir))
        for future in concurrent.futures.as_completed(futures):
            future.result()

    typer.echo(typer.style("SUCCESS: export complete", fg=typer.colors.GREEN))


if __name__ == "__main__":
    app()

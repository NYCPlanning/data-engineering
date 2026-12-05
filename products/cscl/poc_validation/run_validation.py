"""
Streams CSCL build outputs and production files from S3 and computes diffs — without
downloading input files to disk or re-running the full build.

Run from the products/cscl directory:
    python poc_validation/run_validation.py --build <build_name>

Diff results are written to output/validation_output/ (one file per CSCL output file)
along with a validation_summary.csv (with each file's record order against prod's, from
file_order.py) and file_order.csv. No input files are written to disk.

The prod version is read from the build metadata by default; override with --prod-version.
"""

import csv
from pathlib import Path

import exports
import file_order
import typer

# TODO: publishing connector refactor - replace with: from dcpy.lifecycle.builds import builds
from dcpy.lifecycle.stores import publishing
from dcpy.lifecycle.stores.models import BuildKey
from dcpy.utils import s3

PRODUCT = "db-cscl"
PROD_BUCKET = "edm-private"
VALIDATION_OUTPUT_DIR = Path("output/validation_output")

# Files present in the build S3 folder that are not CSCL output files
BUILD_METADATA_FILES = {
    "build_metadata.json",
    "log.csv",
    "output.zip",
    "recipe.lock.yml",
    "source_data_versions.csv",
}

app = typer.Typer(add_completion=False)


def _compute_file_diff(
    build_key: BuildKey, filename: str, prod_version: str
) -> tuple[list[str], list[str], int, file_order.OrderComparison]:
    """Stream both files from S3 and return (dev_only_rows, prod_only_rows,
    prod_row_count, record order against prod's).

    Two-directional: dev_only is dev_lines - prod_lines (comm -23), prod_only is
    prod_lines - dev_lines (comm -13). A dev-only-only diff can't see rows prod has that dev
    is missing, which silently undercounts any file where dev is missing real content rather
    than producing spurious extra rows - found via Exception.txt, where a real 4-row diff
    (3 prod-only, 1 dev-only) showed up here as just 1. Keep this in sync with
    poc_validation/validate_outputs.sh, which computes the same thing during a build.
    """
    # TODO: publishing connector refactor - replace with: builds.get_file(build_key.product, build_key.build, filename)
    dev_bytes = publishing.get_file(build_key, filename).read()
    dev_lines = {
        line for line in dev_bytes.decode("latin-1").splitlines() if line.strip()
    }

    prod_bytes = s3.get_file_as_stream(
        PROD_BUCKET, f"cscl_etl/{prod_version}/{filename}"
    ).read()
    prod_lines = {
        line for line in prod_bytes.decode("latin-1").splitlines() if line.strip()
    }

    order = file_order.compare(
        file_order.lines_from_bytes(prod_bytes), file_order.lines_from_bytes(dev_bytes)
    )
    return (
        sorted(dev_lines - prod_lines),
        sorted(prod_lines - dev_lines),
        len(prod_lines),
        order,
    )


@app.command()
def run(
    build: str = typer.Option(..., "--build", "-b", help="Build name, e.g. nightly_qa"),
    prod_version: str | None = typer.Option(
        None,
        "--prod-version",
        "-p",
        help="Prod CSCL version to compare against, e.g. 25a. Defaults to version in build metadata.",
    ),
) -> None:
    """Stream build outputs and prod files from S3 and compute diffs without using disk."""
    build_key = BuildKey(PRODUCT, build)

    if prod_version is None:
        print(f"Reading prod version from build metadata for '{build}'...")
        # TODO: publishing connector refactor - replace with: builds.get_build_metadata(build_key.product, build_key.build).version
        prod_version = publishing.get_build_metadata(build_key).version
    print(f"Prod version: {prod_version}")

    # TODO: publishing connector refactor - replace with: builds.get_filenames(build_key.product, build_key.build)
    all_filenames = publishing.get_filenames(build_key)
    excluded = exports.excluded_filenames()
    cscl_output_filenames = sorted(
        f
        for f in all_filenames
        if "/" not in f and f not in BUILD_METADATA_FILES and f not in excluded
    )
    for filename in sorted(excluded & all_filenames):
        print(f"Skipping {filename}, no production file to compare against")
    print(f"\nValidating {len(cscl_output_filenames)} files...")

    VALIDATION_OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    order_details_path = VALIDATION_OUTPUT_DIR / "file_order.csv"
    order_details_path.unlink(missing_ok=True)
    summary_rows = []
    total_records = 0
    total_mismatched = 0

    for filename in cscl_output_filenames:
        print(f"Validating {filename}")
        dev_only_rows, prod_only_rows, prod_row_count, order = _compute_file_diff(
            build_key, filename, prod_version
        )
        file_order.append_details(order_details_path, filename, order)
        n_dev_only = len(dev_only_rows)
        n_prod_only = len(prod_only_rows)
        n_mismatched = n_dev_only + n_prod_only
        print(f"  Total records:      {prod_row_count}")
        print(
            f"  Mismatched records: {n_mismatched} "
            f"(dev-only: {n_dev_only}, prod-only: {n_prod_only})"
        )
        print(
            f"  Record order:       {order.rows_out_of_order} of "
            f"{order.order_rows_compared} rows out of prod's order"
        )

        total_records += prod_row_count
        total_mismatched += n_mismatched

        output_lines = list(dev_only_rows)
        if prod_only_rows:
            output_lines += ["--- ONLY IN PROD (missing from dev) ---", *prod_only_rows]
        (VALIDATION_OUTPUT_DIR / filename).write_text(
            "\n".join(output_lines), encoding="latin-1"
        )
        summary_rows.append(
            (
                filename,
                prod_row_count,
                n_mismatched,
                n_dev_only,
                n_prod_only,
                *file_order.summary_values(order),
            )
        )

    summary_path = VALIDATION_OUTPUT_DIR / "validation_summary.csv"
    with summary_path.open("w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(
            [
                "filename",
                "prod_row_count",
                "mismatched_rows",
                "dev_only_rows",
                "prod_only_rows",
                *file_order.SUMMARY_COLUMNS,
            ]
        )
        writer.writerows(summary_rows)

    print("\nComparison complete!")
    print(f"Total records:      {total_records}")
    print(f"Mismatched records: {total_mismatched}")
    print(f"Summary written to {summary_path}")


if __name__ == "__main__":
    app()

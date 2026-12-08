"""Build factfinder: plan recipe.yml at a release version, load its inputs, build ACS and
decennial into one output folder, and upload it as a build. Promote and publish it like any
product, with dcpy.lifecycle (see README)."""

import shutil
from pathlib import Path
from typing import Optional

import typer

from dcpy.lifecycle.builds import build, load, metadata, plan

from .paths import ROOT_PATH
from .pipelines import OUTPUT_FOLDER, acs_manual_update, decennial_manual_update

RECIPE = ROOT_PATH / "recipe.yml"

app = typer.Typer(add_completion=False)


def run(version: str, upload: bool = True) -> Path:
    """Plan, load, build and (unless `upload` is False) upload one release. Returns the lock
    file, whose `build_name` is the build id to promote."""
    lockfile = plan.plan(RECIPE, version)
    recipe = plan.recipe_from_yaml(lockfile)
    load_result = load.load_source_data_from_resolved_recipe(lockfile)

    if OUTPUT_FOLDER.is_dir():
        shutil.rmtree(OUTPUT_FOLDER)
    acs_manual_update.build(load_result)
    decennial_manual_update.build(load_result)
    metadata.write_build_metadata(recipe, OUTPUT_FOLDER, load_result)

    if upload:
        build.upload_build(OUTPUT_FOLDER, lockfile)
    typer.echo(f"Build id: {recipe.build_name}")
    return lockfile


@app.command()
def _run(
    version: Optional[str] = typer.Argument(
        None, help="Release version, e.g. 27v1. Not needed with --metadata-only."
    ),
    upload: bool = typer.Option(
        True, "--upload/--no-upload", help="Upload the build to the builds store"
    ),
    metadata_file: Optional[Path] = typer.Option(
        None,
        "--metadata-only",
        help="Only regenerate ACS metadata from this Excel file, into factfinder/data/",
        exists=True,
        file_okay=True,
        dir_okay=False,
    ),
):
    if metadata_file is not None:
        acs_manual_update.run_metadata(metadata_file)
        return
    if version is None:
        raise typer.BadParameter("version is required")
    run(version, upload=upload)


if __name__ == "__main__":
    app()

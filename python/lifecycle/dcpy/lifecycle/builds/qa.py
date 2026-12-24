"""The build's QA stage: first a built-in check that the packaged FGDB layers' stamped
Esri metadata matches their fields (gdb_metadata_drift), then the recipe's stage_config
builds.qa commands (e.g. comparing packaged outputs against production). Commands see
BUILD_DIR, PACKAGE_DIR and QA_DIR, and write their results under QA_DIR
({DCPY_LIFECYCLE_DATA_DIR}/builds/qa/<product>/<version>)."""

import os
from pathlib import Path

import typer

from dcpy.lifecycle.builds import config as build_config
from dcpy.lifecycle.builds import plan
from dcpy.lifecycle.builds.models import Recipe
from dcpy.utils.logging import logger


def _stamped_package_layers(
    recipe: Recipe, package_dir: Path | None = None
) -> list[tuple[str, Path, str]]:
    """(label, FGDB, layer) for every layer the recipe's `package` section stamps, in
    `package_dir` (default: the build's local package folder)."""
    from dcpy.lifecycle.builds import packaging

    assert recipe.version
    package_dir = package_dir or build_config.get_package_output_dir(
        recipe.product, recipe.version
    )
    return [
        (f"{path.relative_to(package_dir)}:{layer}", path, layer)
        for path, layer in packaging.stamped_layers(recipe, package_dir)
    ]


def gdb_metadata_drift(recipe: Recipe, package_dir: Path | None = None) -> list[str]:
    """For every packaged FGDB layer the recipe's `package` section stamps from product
    metadata, compare the attrs in the layer's Esri metadata with the layer's fields, by
    name. Returns one line per
    problem: a missing FGDB or metadata, fields without an attr, attrs without a field.
    Esri-managed fields (OBJECTID, the geometry) aren't layer fields here: their attrs
    (data source Esri) are allowed without one."""
    stamped = _stamped_package_layers(recipe, package_dir) if recipe.package else []
    if not stamped:
        return []
    # local imports: dcpy-geospatial only ships with the `geo` extra
    import pyogrio

    from dcpy.geospatial.gdb import fgdb
    from dcpy.geospatial.shapefile_metadata import Metadata

    problems = []
    for where, path, layer in stamped:
        if not path.exists():
            problems.append(f"{where}: packaged file {path} not found")
            continue
        gdb = fgdb.resolve_gdb_path(path)
        fields = list(pyogrio.read_info(gdb, layer=layer)["fields"])
        xml = pyogrio.read_dataframe(gdb, sql=f"GetLayerMetadata {layer}")
        if not xml.iloc[0, 0]:
            problems.append(f"{where}: no layer metadata")
            continue
        metadata = Metadata.from_xml(xml.iloc[0, 0])
        attrs = [attr.attrlabl.value for attr in metadata.eainfo.detailed.attr]
        # Esri-managed fields (data source Esri: OBJECTID, Shape) aren't layer fields
        system = {
            attr.attrlabl.value
            for attr in metadata.eainfo.detailed.attr
            if attr.attrdefs and attr.attrdefs.value == "Esri"
        }
        if missing := [f for f in fields if f not in attrs]:
            problems.append(f"{where}: fields without metadata: {missing}")
        if extra := [a for a in attrs if a not in fields and a not in system]:
            problems.append(f"{where}: metadata attrs that aren't fields: {extra}")
    return problems


def check_gdb_metadata(recipe: Recipe, package_dir: Path | None = None) -> None:
    """Raise if any stamped FGDB layer's metadata has drifted from its fields."""
    problems = gdb_metadata_drift(recipe, package_dir)
    if problems:
        raise ValueError(
            "FGDB layer metadata doesn't match the layers' fields (update the "
            "product-metadata datasets the recipe names):\n" + "\n".join(problems)
        )
    logger.info("FGDB layer metadata matches the packaged layers' fields")


def run_qa(
    recipe_lock_path: Path,
    product_path: Path | None = None,
    build_folder: Path | None = None,
    package_dir: Path | None = None,
) -> Path:
    """The recipe's QA commands, with BUILD_DIR the build output QA'd (`build_folder`) and
    PACKAGE_DIR its packages (`package_dir`), by default the build's own local folders.
    Returns the QA dir."""
    recipe = plan.recipe_from_yaml(Path(recipe_lock_path))
    assert recipe.version, "Recipe version must be set for QA"
    if build_config.QA_STAGE_KEY not in recipe.stage_config:
        raise ValueError(
            f"Recipe has no stage_config.{build_config.QA_STAGE_KEY}.commands to run"
        )
    dirs = build_config.stage_dirs_env(
        recipe.product, recipe.version, build_folder, package_dir
    )
    Path(dirs["QA_DIR"]).mkdir(parents=True, exist_ok=True)
    os.environ.update(dirs)
    logger.info(f"Running QA for {recipe.product} {recipe.version}: {dirs}")
    if recipe.package:
        check_gdb_metadata(recipe, package_dir)

    from dcpy.lifecycle.builds.build import run_build_commands

    run_build_commands(
        product_path=product_path or Path.cwd(),
        recipe_lock_path=Path(recipe_lock_path),
        stage_key=build_config.QA_STAGE_KEY,
    )
    return Path(dirs["QA_DIR"])


app = typer.Typer(add_completion=False)


@app.command("run")
def _run(
    recipe_lock_path: Path = typer.Option(
        ..., "--recipe-path", "-r", help="Path of recipe lock file to use"
    ),
    product_path: Path = typer.Option(
        None, "--product-path", "-p", help="Product directory (default: cwd)"
    ),
):
    """Run the recipe's QA commands (stage_config builds.qa)."""
    typer.echo(f"QA outputs: {run_qa(recipe_lock_path, product_path)}")


@app.command("gdb-metadata")
def _gdb_metadata(
    recipe_lock_path: Path = typer.Option(
        ..., "--recipe-path", "-r", help="Path of recipe lock file to use"
    ),
):
    """Check that each packaged FGDB layer's stamped metadata matches its fields."""
    check_gdb_metadata(plan.recipe_from_yaml(Path(recipe_lock_path)))

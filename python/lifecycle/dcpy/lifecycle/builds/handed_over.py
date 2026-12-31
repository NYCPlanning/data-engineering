"""Products made elsewhere and handed over to us (e.g. MIH areas, drawn by GIS): built like any
other product, from a recipe whose one input is the handover, named after the product.

- `recipe.yml` reads the upload from the private store (`edm.private`: on Azure the recipes
  bucket's inbox, `inbox/<product>/<version>/`), laid out `{dataset}/{filename}` as product
  metadata names the files. Its version is pinned to the input's: a build launched with a
  version reads that upload, one launched without reads the freshest.
- Its transform, `copy_inputs`, puts the input's files in the build output as they are.
- Its `package` section copies each product-metadata file into its dataset's package.
- `recipe-<destination>.yml` (e.g. `recipe-bytes.yml`) is the same build reading the files
  where the version is published (destination_files.ProductFilesConnector), for products
  released there before they're uploaded to us.

The build is then promoted, reviewed and published like any other. `recipes` writes these
recipes from product metadata; `uploads` lists what's uploaded, for a sensor to build.
"""

import os
import shutil
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

import typer
import yaml

from dcpy.configuration import PRODUCTS_DIR
from dcpy.lifecycle import destination_files
from dcpy.lifecycle.products import RECIPE_FILE
from dcpy.utils.logging import logger

COPY_INPUTS = "dcpy.lifecycle.builds.handed_over:copy_inputs"
DEFAULT_SOURCE = "edm.private"


def copy_inputs() -> None:
    """Build command: every input loaded as a file, copied into the build output
    (BUILD_ENV_OUTPUT_DIR) as it is; a folder's contents at the output's root."""
    from dcpy.lifecycle.builds.load import get_build_metadata
    from dcpy.lifecycle.builds.models import InputDatasetDestination

    output = Path(os.environ["BUILD_ENV_OUTPUT_DIR"])
    load_result = get_build_metadata(output).load_result
    assert load_result, "build_metadata.json has no load_result"
    copied = 0
    imported = [
        ds for by_version in load_result.datasets.values() for ds in by_version.values()
    ]
    for ds in imported:
        if ds.destination_type != InputDatasetDestination.file:
            continue
        source = Path(str(ds.destination))
        files = (
            [(p, p.relative_to(source)) for p in source.rglob("*") if p.is_file()]
            if source.is_dir()
            else [(source, Path(source.name))]
        )
        for path, relative in files:
            target = output / relative
            if target.exists():
                raise FileExistsError(f"{ds.id}'s {relative} is in the build already")
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(path, target)
            copied += 1
    logger.info(f"Copied {copied} input file(s) into {output}")


def upload_source(recipe_path: Path) -> str | None:
    """The source of a recipe's input named after its product, its upload: the connector a
    product made elsewhere is uploaded to. None for a recipe without one. Read as plain YAML."""
    recipe = yaml.safe_load(recipe_path.read_text()) or {}
    inputs = recipe.get("inputs") or {}
    for ds in inputs.get("datasets") or []:
        if (ds.get("name") or ds.get("id")) == recipe.get("product"):
            return ds.get("source") or (inputs.get("dataset_defaults") or {}).get(
                "source"
            )
    return None


@dataclass(frozen=True)
class Upload:
    """One version of a product made elsewhere, uploaded to its recipe's input source."""

    product: str
    version: str
    location: str  # `{connector}:{product}/{version}/`
    time: datetime  # its newest file's
    files: int


def uploads(products_dir: Path = PRODUCTS_DIR) -> list[Upload]:
    """Every version uploaded of each product whose recipe.yml reads its own upload from a
    storage connector (one whose files can be listed). One listing per product."""
    from dcpy.lifecycle import products
    from dcpy.lifecycle.connector_registry import connectors

    found = []
    for product in products.buildable(products_dir):
        source = upload_source(product.recipe_path)
        if not source:
            continue
        storage = getattr(connectors[source], "storage", None)
        if not hasattr(storage, "list_files"):
            logger.info(f"{product.name}'s upload source {source} can't be listed")
            continue
        by_version: dict[str, list[datetime | None]] = {}
        for key, modified in storage.list_files(f"{product.name}/"):  # type: ignore[union-attr]
            parts = key.split("/")
            if len(parts) < 3 or not parts[-1]:
                continue  # a file beside the version folders, or a folder marker
            by_version.setdefault(parts[1], []).append(modified)
        for version, times in sorted(by_version.items()):
            known = [t for t in times if t is not None]
            if not known:
                continue
            found.append(
                Upload(
                    product=product.name,
                    version=version,
                    location=f"{source}:{product.name}/{version}/",
                    time=max(known),
                    files=len(times),
                )
            )
    return found


### Recipes, from product metadata
def _dataset_files(dataset_md, destination: str | None) -> list[tuple[str, str]]:
    """(file id, filename) of each file a destination of the dataset lists, or only
    `destination`, in product metadata's order."""
    listed = {
        f.id
        for d in dataset_md.destinations
        if destination is None or d.id == destination
        for f in d.files
    }
    return [
        (f.file.id, f.file.filename)
        for f in dataset_md.files
        if f.file.id in listed
        and f.file.type not in destination_files.GENERATED_FILE_TYPES
    ]


def _package(product_md, destination: str | None = None) -> dict:
    entries = []
    for dataset_id in product_md.metadata.datasets:
        dataset = product_md.dataset(dataset_id)
        for file_id, filename in _dataset_files(dataset, destination):
            entries.append(
                {
                    "dataset": dataset_id,
                    "input": f"{dataset_id}/{filename}",
                    "format": "copy",
                    "file_id": file_id,
                }
            )
    return {"files": entries}


def _input(product: str, source: str) -> dict:
    return {
        "name": product,
        "source": source,
        "file_type": "Other",
        "destination": "file",
    }


def _name(product_md) -> str:
    datasets = product_md.metadata.datasets
    if len(datasets) == 1:
        return product_md.dataset(datasets[0]).attributes.display_name
    return product_md.metadata.id.replace("_", " ").title()


def _dump(recipe: dict, header: str) -> str:
    """The recipe as YAML, its package entries one line each."""
    package = recipe.pop("package", None)
    text = yaml.safe_dump(recipe, sort_keys=False, width=100)
    if package:
        lines = ["package:", "  files:"]
        for entry in package["files"]:
            flow = yaml.safe_dump(
                entry, default_flow_style=True, sort_keys=False, width=1000
            )
            lines.append(f"  - {flow.strip()}")
        text += "\n".join(lines) + "\n"
    return header + text


def recipes(
    product: str,
    source: str = DEFAULT_SOURCE,
    destinations: dict[str, str] | None = None,
) -> dict[str, str]:
    """{filename: YAML} of a product made elsewhere's recipes: `recipe.yml`, reading its
    upload from `source`, and per {destination id: connector} of `destinations` that some
    dataset has, `recipe-<destination id>.yml`, reading it there."""
    from dcpy.lifecycle import product_metadata

    product_md = product_metadata.load().product(product)
    package = _package(product_md)
    written = {
        RECIPE_FILE: _dump(
            {
                "name": _name(product_md),
                "product": product,
                "version_strategy": {"pin_to_source_dataset": product},
                "inputs": {"datasets": [_input(product, source)]},
                "stage_config": {
                    "builds.build": {
                        "commands": [
                            {
                                "name": "copy_inputs",
                                "run": COPY_INPUTS,
                                "command_type": "python",
                            }
                        ]
                    }
                },
                "package": package,
            },
            f"# Made elsewhere and handed over: the build packages the upload as it is, from\n"
            f"# {source}, {product}/<version>/{{dataset}}/{{filename}}\n"
            f"# (dcpy.lifecycle.builds.handed_over, which wrote this).\n",
        )
    }
    for destination, connector in (destinations or {}).items():
        at_destination = _package(product_md, destination)
        if not at_destination["files"]:
            continue
        variant = {
            "name": f"{_name(product_md)} (from {destination})",
            "product": product,
            "base_recipe": RECIPE_FILE,
            "version_strategy": {"pin_to_source_dataset": product},
            "inputs": {"datasets": [_input(product, connector)]},
        }
        if at_destination != package:
            variant["package"] = at_destination
        written[f"recipe-{destination}.yml"] = _dump(
            variant,
            f"# recipe.yml, reading the version's files at destination {destination}\n"
            f"# instead of the upload (dcpy.lifecycle.builds.handed_over, which wrote this).\n",
        )
    return written


app = typer.Typer(add_completion=False)


@app.command("recipes")
def _cli_recipes(
    products: list[str] = typer.Argument(..., help="Products with metadata"),
    source: str = typer.Option(
        DEFAULT_SOURCE, help="Connector the uploads are read from"
    ),
    destination: list[str] = typer.Option(
        [],
        help="<destination id>=<connector>: also write recipe-<destination id>.yml, reading "
        "the files there, e.g. bytes=bytes.products",
    ),
    products_dir: Path = typer.Option(PRODUCTS_DIR, help="Where products' folders are"),
):
    """Write the recipes of products made elsewhere from their product metadata."""
    destinations = dict(d.split("=", 1) for d in destination)
    for product in products:
        folder = products_dir / product
        folder.mkdir(parents=True, exist_ok=True)
        for filename, text in recipes(product, source, destinations).items():
            (folder / filename).write_text(text)
            typer.echo(f"Wrote {folder / filename}")

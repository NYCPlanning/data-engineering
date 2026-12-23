"""Every product recipe's `package` section, checked against the repo: each product we
build packages its outputs, its entries name plausible build files, its product-metadata
matches are real, and no dataset folder gets two files of one name."""

from collections import Counter
from pathlib import Path, PurePosixPath

import pytest

from dcpy.configuration import PRODUCTS_DIR
from dcpy.lifecycle import product_metadata, products
from dcpy.lifecycle.builds import config as build_config
from dcpy.lifecycle.builds import plan
from dcpy.lifecycle.builds.models import PackageFormat, Recipe

pytestmark = pytest.mark.skipif(
    not PRODUCTS_DIR.is_dir(), reason="needs the repo's products/"
)

# Buildable (a recipe.yml) but with nothing the build stage runs: no package section
WITHOUT_BUILD = {
    "factfinder",  # built by its own run.py, outside the build stage's commands
    "melissa",  # inputs only; geocoded by its own scripts
}

VERSION = "26v1"  # what a recipe's `{{ version }}` renders to here


def _recipe_paths() -> list[Path]:
    if not PRODUCTS_DIR.is_dir():
        return []
    return sorted(
        p
        for p in PRODUCTS_DIR.glob("*/recipe*.yml")
        if not p.name.endswith(".lock.yml")
        and not products.is_collected(p)
        and p.parent.name not in WITHOUT_BUILD
    )


def _id(path: Path) -> str:
    return f"{path.parent.name}/{path.name}"


@pytest.fixture(scope="module")
def org_md():
    return product_metadata.load(version=VERSION)


def _load(path: Path) -> Recipe:
    return plan.recipe_from_yaml(path, version=VERSION)


@pytest.mark.parametrize("recipe_path", _recipe_paths(), ids=_id)
def test_product_has_a_package_section(recipe_path: Path):
    recipe = _load(recipe_path)
    if recipe.base_recipe:
        pytest.skip("inherits its base recipe's build")
    assert build_config.BUILD_STAGE_KEY in recipe.stage_config, "no build stage"
    assert recipe.package and recipe.package.files, (
        f"{recipe.product} builds but packages nothing: add a `package` section"
    )


@pytest.mark.parametrize("recipe_path", _recipe_paths(), ids=_id)
def test_package_section(recipe_path: Path, org_md):
    recipe = _load(recipe_path)
    if not recipe.package:
        pytest.skip("no package section")
    product_dir = recipe_path.parent
    md_product = recipe.package.metadata_product or recipe.product
    md_datasets = (
        set(org_md.product(md_product).metadata.datasets)
        if md_product in org_md.metadata.products
        else set()
    )

    # (dataset, archive, filename): entries sharing an archive are files inside it
    names: Counter[tuple[str, str | None, str]] = Counter()
    for entry in recipe.package.files:
        if entry.module:
            module = product_dir / entry.module.partition(":")[0]
            assert module.is_file(), f"{entry.label}: no module {module}"
        if entry.format == PackageFormat.copy:
            source = PurePosixPath(entry.input_names[0])
            assert not source.is_absolute() and ".." not in source.parts, (
                f"{entry.label}: a copy input is a path inside the build output"
            )
            assert source.suffix, f"{entry.label}: {source} doesn't look like a file"
        for dataset in entry.datasets:
            # an FGDB whose layers name their own metadata datasets is stamped per layer
            per_layer = any(layer.metadata_dataset for layer in entry.gdb_layers)
            if entry.file_id and not per_layer:
                assert dataset in md_datasets, (
                    f"{entry.label}: file_id {entry.file_id}, but product metadata "
                    f"has no dataset {md_product}.{dataset}"
                )
                md_file = (
                    org_md.product(md_product)
                    .dataset(dataset)
                    .get_file_and_overrides(entry.file_id)
                    .file
                )
                # distribute finds a file by product metadata's filename. A copied file
                # is only matched to be found (nothing stamps it), so it takes that name.
                if entry.format == PackageFormat.copy:
                    assert entry.output_filename == md_file.filename, (
                        f"{entry.label}: packaged as {entry.output_filename}, but "
                        f"product metadata's {dataset}.{entry.file_id} is "
                        f"{md_file.filename}"
                    )
            if entry.output_filename:
                names[(dataset, entry.archive, entry.output_filename)] += 1

    duplicates = {k: n for k, n in names.items() if n > 1}
    assert not duplicates, f"two files of one name in a dataset folder: {duplicates}"


def test_package_datasets_are_assets():
    """Dagster defines a package asset per dataset a recipe's package section names."""
    assert products.package_datasets("pluto") == ["change_file", "dof", "pluto", "qaqc"]
    assert "ztl" in products.package_datasets("zoningtaxlots")

"""Every product recipe's `package` section, checked against the repo: each product we
build packages its outputs (a derived recipe, e.g. pluto's minor, its base's), its entries
name plausible build files, its product-metadata matches are real, and no dataset folder
gets two files of one name."""

from collections import Counter
from pathlib import Path, PurePosixPath

import pytest
import yaml

from dcpy.configuration import PRODUCTS_DIR
from dcpy.lifecycle import config, product_metadata, products
from dcpy.lifecycle.builds import config as build_config
from dcpy.lifecycle.builds import packaging, plan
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
    """Product metadata as packaging reads it for a build of VERSION: every product's
    current version is VERSION (see packaging._Metadata)."""
    snippets = Path(config.CONF["product_metadata"]["repo_path"]) / "snippets"
    strings = yaml.safe_load((snippets / "strings.yml").read_text()) or {}
    current = {k: VERSION for k in strings if k.startswith("current_version_")}
    return product_metadata.load(version=VERSION, **current)


def _load(path: Path) -> Recipe:
    """The recipe as planning makes it, merged with its base recipe."""
    recipe = plan.recipe_from_yaml(path, version=VERSION)
    recipe.version = recipe.version or VERSION
    plan._merge_base_recipe_inputs(recipe, path, None)
    return recipe


# Copied files product metadata matches under another name than its own (distribute finds
# them by file_id), beyond a csv whose product-metadata file is a zip of it
OTHER_NAMES = {
    # product metadata's filename has a typo: HousingDB_by_20202_CensusBlock.csv
    ("developments", "housing_database_by_2020_census_block", "csv"),
}


@pytest.mark.parametrize("recipe_path", _recipe_paths(), ids=_id)
def test_product_has_a_package_section(recipe_path: Path):
    recipe = _load(recipe_path)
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
        if entry.format == PackageFormat.copy and not entry.copies_many:
            source = PurePosixPath(entry.input_names[0])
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
                # distribute finds a matched file by file_id, whatever its name, but a
                # copied file takes product metadata's (versioned names rendered with
                # the build's version), unless it's another kind of file (a csv,
                # where product metadata has a zip of it).
                other_kind = (
                    PurePosixPath(entry.output_filename or "").suffix
                    != PurePosixPath(md_file.filename).suffix
                )
                if entry.format == PackageFormat.copy and not (
                    other_kind or (md_product, dataset, entry.file_id) in OTHER_NAMES
                ):
                    assert entry.output_filename == md_file.filename, (
                        f"{entry.label}: packaged as {entry.output_filename}, but "
                        f"product metadata's {dataset}.{entry.file_id} is "
                        f"{md_file.filename}"
                    )
            if entry.output_filename:
                names[(dataset, entry.archive, entry.output_filename)] += 1

    duplicates = {k: n for k, n in names.items() if n > 1}
    assert not duplicates, f"two files of one name in a dataset folder: {duplicates}"


def test_derived_recipe_inherits_package():
    """pluto's minor recipe sets no package section: it packages as the major build."""
    pluto = PRODUCTS_DIR / "pluto"
    minor = _load(pluto / "recipe-minor.yml")
    assert minor.base_recipe and minor.package
    assert minor.package == _load(pluto / "recipe.yml").package


def test_versioned_filenames_match_product_metadata(org_md):
    """Files product metadata names with the version (developments' shapefiles, cdbg's
    FGDB) take that name, rendered with the build's version."""
    for product, dataset, file_id, name in [
        (
            "cdbg",
            "cdbg",
            "fgdb",
            f"nyc_cdbg_eligible_2020_census_tracts_{VERSION}_gdb.zip",
        ),
        (
            "developments",
            "housing_database",
            "shapefile",
            f"nychousingdb_{VERSION}_shp.zip",
        ),
        (
            "developments",
            "housing_database_by_2020_census_tract",
            "shapefile",
            f"nychdb_ctract_{VERSION}_shp.zip",
        ),
    ]:
        recipe = _load(PRODUCTS_DIR / product / "recipe.yml")
        assert recipe.package
        [entry] = [
            e
            for e in recipe.package.files
            if dataset in e.datasets and e.file_id == file_id
        ]
        assert entry.output_filename == name
        md_file = (
            org_md.product(product).dataset(dataset).get_file_and_overrides(file_id)
        )
        assert md_file.file.filename == name


def test_cscl_lion_gdb_is_recorded_for_distribute():
    """CSCL's LION gdb is written under prod's name, not product metadata's
    (nyclion.gdb.zip): packaging records it under its file_id for distribute."""
    recipe = _load(PRODUCTS_DIR / "cscl" / "recipe.yml")
    assert recipe.package
    [entry] = [e for e in recipe.package.files if e.file_id == "lion_gdb"]
    metadata = packaging._Metadata("cscl", recipe.version)
    assert packaging.matched_path(entry, "lion", metadata) == (
        "lion_gdb",
        f"dataset_files/nyclion_{VERSION}.zip",
    )


def test_package_datasets_are_assets():
    """Dagster defines a package asset per dataset a recipe's package section names."""
    assert products.package_datasets("pluto") == ["change_file", "dof", "pluto", "qaqc"]
    assert "ztl" in products.package_datasets("zoningtaxlots")

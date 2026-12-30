"""recipe.yml's package section: every file is stamped from the product metadata it's
meant to be, and QA finds what it reads (poc_validation/exports.py)."""

import sys
from pathlib import Path

import pytest

from dcpy.lifecycle import product_metadata
from dcpy.lifecycle.builds import plan
from dcpy.lifecycle.builds.models import PackageFormat

PRODUCT = Path(__file__).parent.parent
sys.path.insert(0, str(PRODUCT / "poc_validation"))

import exports  # noqa: E402


@pytest.fixture(scope="module")
def recipe():
    return plan.recipe_from_yaml(PRODUCT / "recipe.yml")


@pytest.fixture(scope="module")
def cscl_md(recipe):
    return product_metadata.load(version=recipe.version).product("cscl")


def test_every_shapefile_is_stamped_from_its_dataset(recipe, cscl_md):
    """Each district shapefile goes in its product-metadata dataset's folder, under the
    filename of one of that dataset's shapefile files, so it's stamped (.shp.xml)."""
    shapefiles = [
        f for f in recipe.package.files if f.format == PackageFormat.shapefile
    ]
    assert len(shapefiles) == 38
    for entry in shapefiles:
        (dataset,) = entry.datasets
        md = cscl_md.dataset(dataset)
        matches = [
            f
            for f in md.files
            if f.file.filename == entry.output_filename and f.file.type == "shapefile"
        ]
        assert len(matches) == 1, f"{dataset}/{entry.output_filename}"


def test_every_fgdb_layer_is_stamped_from_its_dataset(recipe, cscl_md):
    """Each FGDB layer names a product-metadata dataset that has the entry's file and
    documents the layer."""
    fgdbs = [f for f in recipe.package.files if f.format == PackageFormat.fgdb]
    assert {f.file_id for f in fgdbs} == {"lion_gdb", "districts_gdb"}
    for entry in fgdbs:
        (dataset,) = entry.datasets
        for layer in entry.gdb_layers:
            md = cscl_md.dataset(layer.metadata_dataset or dataset)
            layer_md = md.calculate_layer_dataset_metadata(
                file_id=entry.file_id, layer=layer.layer_name
            )
            assert layer_md.columns, f"{entry.file_id}:{layer.layer_name}"


def test_qa_reads_the_flat_files_and_layers():
    flat = exports.flat_files(PRODUCT / "recipe.yml")
    assert len(flat) == 53
    assert {f.format for f in flat} == {"dat", "csv"}
    assert all(f.custom.get("qa_group") for f in flat)
    layers = exports.gdb_layers(PRODUCT / "recipe.yml")
    assert len(layers) == 47
    assert {lyr.filename for lyr in layers} == {
        "nyclion_26d.zip",
        "v26D_Districts.gdb.zip",
    }
    assert sum(lyr.geometry_type == "polygons" for lyr in layers) == 43


def test_flat_files_ship_in_one_zip(recipe):
    flat = [
        f
        for f in recipe.package.files
        if f.format in (PackageFormat.dat, PackageFormat.csv)
    ]
    assert {(tuple(f.datasets), f.archive) for f in flat} == {
        (("flat_files",), "flat_files.zip")
    }

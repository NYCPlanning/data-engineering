# These are tests to be run after a full build
import os

import pytest
from build_scripts import PG_CLIENT

# TODO: publishing connector refactor - replace with: from dcpy.lifecycle.builds import builds
from dcpy.lifecycle.stores import publishing
from dcpy.lifecycle.stores.models import BuildKey

PRODUCT_S3_NAME = "db-template"


def _build_key() -> BuildKey:
    """The id planning assigned, passed on by the build job (template_build.yml)."""
    return BuildKey.from_build_id(PRODUCT_S3_NAME, os.environ["TEMPLATE_BUILD_ID"])


# * test Transform stage
@pytest.mark.end_to_end()
def test_transform_staging():
    expected_build_tables = [
        "stg_nypl_libraries",
        "stg_bpl_libraries",
        "stg_qpl_libraries",
        "stg_dpr_parksproperties",
        "stg_dpr_greenthumb",
        "boroughs",
    ]
    actual_tables = PG_CLIENT.get_schema_tables()
    for table in expected_build_tables:
        assert table in actual_tables


# * test Export stage
@pytest.mark.end_to_end()
def test_export_build():
    # TODO: publishing connector refactor - replace with: builds.list_builds(product=_build_key().product)
    assert _build_key().build_id in publishing.get_builds(product=_build_key().product)


@pytest.mark.end_to_end()
def test_export_files():
    # Files are now organized in subdirectories:
    # - dataset_files/ contains the actual data files
    # - attachments/ contains data dictionaries and source_data_versions.csv
    # - diagnostics/dbt.zip contains the dbt target directory (zipped to reduce file count)
    # - Root contains metadata files
    expected_export_file_names = {
        # Root files
        "build_metadata.json",
        "recipe.lock.yml",
        "output.zip",
        # Attachments
        "attachments/source_data_versions.csv",
        "attachments/data_dictionary.yml",
        "attachments/data_dictionary.pdf",
        "attachments/data_dictionary.xlsx",
        # Dataset files
        "dataset_files/templatedb.csv",
        "dataset_files/templatedb.parquet",
        "dataset_files/templatedb_points.shp.zip",
        "dataset_files/templatedb_polygons.zip",
        "dataset_files/templatedb.zip",
        "dataset_files/templatedb.gpkg",
        # Diagnostics
        "diagnostics/dbt.zip",
    }
    # TODO: publishing connector refactor - replace with: builds.get_filenames(_build_key().product, _build_key().build)
    actual_files = publishing.get_filenames(_build_key())

    # Check that all expected files are present
    assert expected_export_file_names.issubset(actual_files), (
        f"Missing files: {expected_export_file_names - actual_files}"
    )

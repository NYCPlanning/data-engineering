import shutil
from pathlib import Path

import pandas as pd
import pytest

from dcpy.connectors.hybrid_pathed_storage import PathedStorageConnector, StorageType
from dcpy.lifecycle import connector_registry
from dcpy.lifecycle.builds import load, plan
from dcpy.lifecycle.builds.models import InputDatasetDestination
from dcpy.lifecycle.stores import connectors
from dcpy.lifecycle.stores.models import LAYOUT, DraftKey, PublishKey
from dcpy.utils import postgres

RESOURCES = Path(__file__).parent / "resources"
RECIPE_PATH = RESOURCES / "recipe.yml"
RECIPE_WITH_JSON_PATH = RESOURCES / "recipe_with_json_input.yml"

assert RESOURCES.exists()

FACTFINDER_DRAFT = DraftKey("factfinder", "2023v1", "1-initial-build")
FACTFINDER_PUBLISHED = PublishKey("factfinder", "2023v1")


@pytest.fixture(autouse=True)
def publishing_stores(tmp_path):
    """Drafts and published stores on local disk, holding one factfinder draft and release.
    Recipes inputs still come from the test recipes bucket."""
    root = tmp_path / "publishing"
    draft_files = root / LAYOUT.files_path(FACTFINDER_DRAFT) / "decennial_2010"
    draft_files.mkdir(parents=True)
    (draft_files / "decennial.csv").write_text("geoid,value\n1,10\n2,20\n")
    published_files = root / LAYOUT.files_path(FACTFINDER_PUBLISHED) / "decennial_2010"
    published_files.mkdir(parents=True)
    shutil.copy(RESOURCES / "sample_recipe_input.json", published_files)

    storage = PathedStorageConnector.from_storage_kwargs(
        conn_type="local_publishing",
        storage_backend=StorageType.LOCAL,
        local_dir=root,
    )
    connector_registry.connectors.register(
        connectors.create_drafts_connector(storage), conn_type="edm.publishing.drafts"
    )
    connector_registry.connectors.register(
        connectors.create_published_connector(storage),
        conn_type="edm.publishing.published",
    )
    yield
    connector_registry.reload()


def test_resolving_and_loading_recipes(tmp_path, pg_client: postgres.PostgresClient):
    temp_dir = Path(tmp_path)
    temp_recipe_path = temp_dir / "recipe.yml"

    shutil.copyfile(RECIPE_PATH, temp_recipe_path)
    lock_path = plan.plan(temp_recipe_path)
    recipe = plan.recipe_from_yaml(lock_path)
    load_result = load.load_source_data_from_resolved_recipe(lock_path)

    recipe_pg_dataset_table_names = {
        ds.import_as or ds.id
        for ds in recipe.inputs.datasets
        if ds.destination == InputDatasetDestination.postgres
    }
    # Assuming a single version of each
    loaded_datasets = [
        load_result.get_latest_version(ds_name)
        for ds_name in load_result.datasets.keys()
    ]
    load_result_pg_table_names = {
        str(ds.destination).split(".")[-1]
        for ds in loaded_datasets
        if ds.destination_type == InputDatasetDestination.postgres
    }

    source_data_versions = pd.read_csv(
        lock_path.parent / "source_data_versions.csv", dtype=str
    )
    assert source_data_versions.columns.to_list() == [
        "schema_name",
        "dataset_name",
        "v",
        "file_type",
        "archive_date",
        "url",
    ]

    assert recipe_pg_dataset_table_names == load_result_pg_table_names

    schema_tables = pg_client.get_schema_tables()
    assert recipe_pg_dataset_table_names.issubset(set(schema_tables)), (
        "The PG sources from the recipe should have been imported"
    )

    assert 1 == pg_client.get_table_row_count(table_name="test_bpl_libraries"), (
        "`test_bpl_libraries` should have been truncated to a single row by the preprocessor"
    )


def test_loading_json(tmp_path, pg_client: postgres.PostgresClient, clean_build_engine):
    """Loads a JSON dataset from the test.edm.publishing.

    The dataset has a list of records with keys = {'a', 'b'}. This tests that the JSON has
    been preprocessed (upcasing the keys) and inserted into PG correctly.
    """

    temp_dir = Path(tmp_path)
    temp_recipe_path = temp_dir / "recipe.yml"

    shutil.copyfile(RECIPE_WITH_JSON_PATH, temp_recipe_path)
    lock_path = plan.plan(temp_recipe_path)
    recipe = plan.recipe_from_yaml(lock_path)
    load.load_source_data_from_resolved_recipe(lock_path)

    table_name = recipe.inputs.datasets[0].import_as
    assert table_name in pg_client.get_schema_tables(), (
        "The table should hav been created."
    )

    table_data = pg_client.read_table_df(table_name)

    # TODO: This should really use the raw pulled JSON file. Blocked from doing that atm
    # by the bug around duplicated recipe dataset ids.
    assert {"A", "B"}.issubset(table_data.to_dict()), (
        "The column names should have been upcased by the preprocessor."
    )

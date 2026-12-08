import typer

from dcpy.connectors.ingest_datastore import DatasetType
from dcpy.lifecycle import data_loader
from dcpy.lifecycle.builds.models import InputDataset
from dcpy.lifecycle.connector_registry import connectors
from dcpy.utils.postgres import PostgresClient

source = "edm.recipes.datasets"
connector = connectors[source]


def import_dataset_to_db(
    dataset_id: str = typer.Argument(
        help="Dataset id to import from edm-recipes to database",
    ),
    version: str = typer.Option(
        None,
        "-v",
        "--version",
        help="Dataset version",
    ),
):
    """
    Imports a dataset into database. If no version is provided, the latest
    version is determined automatically.

    Datasets of type 'library' use pgdump to maintain legacy compatibility,
    while 'ingest' datasets use parquet.

    The dataset version is recorded in the database at the end of the process.
    """
    pg_client = PostgresClient()

    version = connector.get_latest_version(dataset_id)

    file_type = (
        DatasetType.pg_dump
        if connector._is_library(dataset_id, version)
        else DatasetType.parquet
    )

    ds = InputDataset(
        id=dataset_id,
        version=version,
        file_type=file_type,
        destination="postgres",
        source=source,
    )
    data_loader.import_dataset(ds, "builds", pg_client)

    print(f"NAME: {dataset_id} VERSION: {version} is loaded in postgres!")

    record_dataset_version(dataset_id, version, pg_client)


def record_dataset_version(
    dataset_id: str,
    version: str,
    pg_client: PostgresClient,
):
    """Log dataset name and version in database table 'versions'."""
    query = f"""
        DELETE FROM versions WHERE datasource = '{dataset_id}';
        INSERT INTO versions VALUES ('{dataset_id}', '{version}');
    """
    pg_client.execute_query(query=query)


if __name__ == "__main__":
    typer.run(import_dataset_to_db)

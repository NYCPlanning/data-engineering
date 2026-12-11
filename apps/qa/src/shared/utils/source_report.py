# functions used to generate source data reports
from typing import cast

import pandas as pd
import streamlit as st

from app_globals import QAQC_DB_SCHEMA_SOURCE_DATA
from dcpy.connectors.ingest_datastore import DatasetType
from dcpy.lifecycle import data_loader
from dcpy.lifecycle.builds import builds, drafts, published
from dcpy.lifecycle.builds.models import InputDataset
from dcpy.lifecycle.stores.models import BuildKey, DraftKey, ProductKey, PublishKey
from shared.constants import construct_dataset_by_version


def dataframe_style_source_report_results(value) -> str:
    color = "rgba(0,155,0,.2)" if value else "rgba(155,0,0,.2)"
    return f"background-color: {color}"


def get_source_data_versions(product_key: ProductKey) -> pd.DataFrame:
    """Get source data versions from any lifecycle stage."""
    if isinstance(product_key, BuildKey):
        return builds.get_source_data_versions(product_key.product, product_key.build)
    elif isinstance(product_key, DraftKey):
        return drafts.get_source_data_versions(
            product_key.product, product_key.version, product_key.revision
        )
    elif isinstance(product_key, PublishKey):
        return published.get_source_data_versions(
            product_key.product, product_key.version
        )
    else:
        raise TypeError(
            f"Unsupported product key type for source data versions: {type(product_key)}"
        )


@st.cache_data(ttl=600)
def get_source_data_versions_cached(product_key: ProductKey) -> pd.DataFrame:
    """Cached version for use in Streamlit apps."""
    return get_source_data_versions(product_key)


def get_source_dataset_ids(product_key: ProductKey) -> list[str]:
    """Gets names of source products used in build
    TODO this should not come from publishing, but should be defined in code for each data product
    """
    source_data_versions = get_source_data_versions(product_key)
    return sorted(source_data_versions.index.values.tolist())


def get_source_data_versions_to_compare(
    reference_product_key: ProductKey,
    staging_product_key: ProductKey,
):
    # TODO (nice-to-have) add column with links to ingest templates
    reference_source_data_versions = get_source_data_versions(reference_product_key)
    latest_source_data_versions = get_source_data_versions(staging_product_key)
    source_data_versions = reference_source_data_versions.merge(
        latest_source_data_versions,
        left_index=True,
        right_index=True,
        suffixes=("_reference", "_latest"),
    )
    source_data_versions.sort_index(ascending=True, inplace=True)

    return source_data_versions


def compare_source_data_columns(source_report_results: dict, pg_client) -> dict:
    for dataset_id in source_report_results:
        reference_table = construct_dataset_by_version(
            dataset_id, source_report_results[dataset_id]["version_reference"]
        )
        latest_table = construct_dataset_by_version(
            dataset_id, source_report_results[dataset_id]["version_latest"]
        )
        reference_columns = pg_client.get_table_columns(table_name=reference_table)
        latest_columns = pg_client.get_table_columns(table_name=latest_table)
        source_report_results[dataset_id]["same_columns"] = (
            reference_columns == latest_columns
        )
    return source_report_results


def compare_source_data_row_count(source_report_results: dict, pg_client) -> dict:
    for dataset_name in source_report_results:
        reference_table = construct_dataset_by_version(
            dataset_name, source_report_results[dataset_name]["version_reference"]
        )
        latest_table = construct_dataset_by_version(
            dataset_name, source_report_results[dataset_name]["version_latest"]
        )
        reference_row_count = pg_client.get_table_row_count(table_name=reference_table)
        latest_row_count = pg_client.get_table_row_count(table_name=latest_table)
        source_report_results[dataset_name]["same_row_count"] = (
            reference_row_count == latest_row_count
        )
    return source_report_results


def load_source_data_to_compare(
    dataset: str, source_data_versions: pd.DataFrame, pg_client
) -> list[str]:
    status_messages = []
    version_reference = cast(
        str, source_data_versions.loc[dataset]["version_reference"]
    )
    version_staging = cast(str, source_data_versions.loc[dataset]["version_latest"])
    print(f"⏳ Loading {dataset} ({version_reference}, {version_staging}) ...")
    for version in [version_reference, version_staging]:
        status_message = load_source_data(
            dataset_id=dataset, version=version, pg_client=pg_client
        )
        status_messages.append(status_message)

    return status_messages


def load_source_data(dataset_id: str, version: str, pg_client) -> str:
    dataset_by_version = construct_dataset_by_version(dataset_id, version)
    schema_tables = pg_client.get_schema_tables()

    if dataset_by_version in schema_tables:
        return (
            f"Database already has `{QAQC_DB_SCHEMA_SOURCE_DATA}.{dataset_by_version}`"
        )

    ds_type = DatasetType.pg_dump
    data_loader.import_dataset(
        InputDataset(
            id=dataset_id,
            version=version,
            source="edm.recipes.datasets",
            file_type=ds_type,
            custom={"file_type": ds_type},
            import_as=dataset_by_version,
        ),
        stage="builds.qa",
        pg_client=pg_client,
    )
    return f"Loaded `{QAQC_DB_SCHEMA_SOURCE_DATA}.{dataset_by_version}`"

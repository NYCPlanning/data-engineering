"""Bytes vs Open Data: is each Open Data destination on the version Bytes has?

Versions come from dcpy.lifecycle.destination_versions: the version catalog where it has them,
else listed live from Bytes and Open Data."""

from typing import NamedTuple

import pandas as pd

from dcpy.lifecycle import product_metadata
from dcpy.lifecycle.connector_registry import connectors
from dcpy.lifecycle.destination_versions import (
    Comparison,
    FuzzyVersion,
    VersionRef,
    latest_versions,
)

__all__ = ["FuzzyVersion", "run"]

OPEN_DATA = "open_data"
BYTES = "bytes"


def open_data_page_url(four_four: str) -> str:
    return f"https://data.cityofnewyork.us/d/{four_four}"


def sort_by_outdated_products(df):
    """
    Sort dataframe to show products with outdated datasets first.
    Products with any outdated datasets appear at the top.
    Also prioritizes products with open_data_versions over those with all blank versions.
    """
    # Create a summary of outdated status by product
    product_status = (
        df.groupby("product")["up_to_date"].agg(["all", "sum", "count"]).reset_index()
    )
    product_status["has_outdated"] = ~product_status["all"]
    product_status["outdated_count"] = product_status["count"] - product_status["sum"]

    # Add flag for products that have any open_data_versions (not all blank/missing)
    product_has_data = (
        df.groupby("product")["open_data_versions"]
        .apply(
            lambda x: x.apply(
                lambda v: bool(v and (v != [] if isinstance(v, list) else True))
            ).any()
        )
        .reset_index()
    )
    product_has_data.columns = ["product", "has_open_data"]
    product_status = product_status.merge(product_has_data, on="product")

    # Sort products:
    # 1. Those with outdated datasets first
    # 2. Those with open data first
    # 3. Then by number of outdated datasets
    product_order = product_status.sort_values(
        ["has_outdated", "has_open_data", "outdated_count"],
        ascending=[False, False, False],
    )["product"].tolist()

    # Reorder the dataframe based on product order
    df_sorted = df.reset_index()
    df_sorted["product_order"] = df_sorted["product"].map(
        {prod: i for i, prod in enumerate(product_order)}
    )
    df_sorted = df_sorted.sort_values(["product_order", "product", "dataset"]).drop(
        "product_order", axis=1
    )

    return df_sorted.set_index(["product", "dataset"])


class MetadataSnapshot(NamedTuple):
    """Everything the comparison needs out of product-metadata, read in a single pass."""

    keys: list[str]
    """Every open_data destination, as product.dataset.destination_id."""
    current_versions: dict[str, str]
    """Per key, the current_version product-metadata declares."""
    four_fours: dict[str, str | None]
    """Per key, the Socrata four-four, for building Open Data page urls."""
    version_tag_in_description: dict[str, bool]
    """Per key, whether the description carries the marker the Open Data version is read back
    out of. Where it doesn't, that dataset's version is unreadable no matter how often it's
    distributed — closing the gap needs a product-metadata edit, not a distribution."""


VERSION_TAG = "Current version:"
"""The marker the Open Data connector (dcpy.gde) greps out of a Socrata description to recover a
dataset's published version."""


def get_metadata_snapshot() -> MetadataSnapshot:
    metadata = product_metadata.load()
    keys = metadata.query_product_dataset_destinations(
        destination_filter={"types": {"open_data"}},
    )
    four_fours = {}
    version_tag_in_description = {}
    for key in keys:
        product, dataset_id, destination_id = key.split(".")
        dataset = metadata.product(product).dataset(dataset_id)
        destination = dataset.get_destination(destination_id)
        four_fours[key] = destination.custom.get("four_four")

        # A destination's files may override the description, so honour an override before
        # looking for the marker — the dataset-level description alone can be misleading.
        description = dataset.attributes.description or ""
        for destination_file in destination.files:
            override = destination_file.dataset_overrides.attributes.description
            if override is not None:
                description = override
                break
        version_tag_in_description[key] = VERSION_TAG in description
    return MetadataSnapshot(
        keys=keys,
        current_versions=get_metadata_versions(metadata),
        four_fours=four_fours,
        version_tag_in_description=version_tag_in_description,
    )


def get_open_data_versions(all_keys):
    """{product.dataset.destination_id: version, or the exception listing it raised}."""
    refs = {k: VersionRef(*k.split(".")) for k in all_keys}
    found = latest_versions(OPEN_DATA, list(refs.values()))
    return {k: found[ref] for k, ref in refs.items()}


def get_bytes_versions(all_keys):
    """{product.dataset: version, or the exception listing it raised}."""
    bytes_keys = {k.rsplit(".", 1)[0] for k in all_keys}
    refs = {k: VersionRef(*k.split(".")) for k in bytes_keys}
    found = latest_versions(BYTES, list(refs.values()))
    return {k: found[ref] for k, ref in refs.items()}


def get_metadata_versions(metadata) -> dict[str, str]:
    """Map each product.dataset.destination_id to the current_version product-metadata declares.

    This is the version a distribution run would stamp onto Open Data — the connector reads a
    dataset's Open Data version back out of its rendered description, so `open_data_versions`
    is really this value as of the *last* run, not a fact about the data itself.
    """
    return dict(
        line.split("|", 1)  # type: ignore[misc]
        for line in metadata.get_all_destination_current_versions()
    )


def render_version(value) -> str:
    """Flatten a fetched version into a string for the dataframe.

    The fetchers record a failure as the exception object itself. Left in place those make the
    version columns heterogeneous `object` columns, which Arrow cannot serialize — so anything
    rendering the frame (Streamlit, parquet) fails on a dataset we merely couldn't reach.
    """
    if isinstance(value, Exception):
        return f"error: {type(value).__name__}"
    if value is None or isinstance(value, list) and not value:
        return ""
    return str(value)


def make_comparison_dataframe(metadata_snapshot, bytes_versions, open_data_versions):
    rows = []
    for key in open_data_versions:
        product, dataset, destination_id = key.split(".")
        four_four = metadata_snapshot.four_fours.get(key)
        open_data_url = open_data_page_url(four_four) if four_four else None
        bytes_url = connectors[BYTES].get_page_url(f"{product}.{dataset}")
        raw_bytes_version = bytes_versions.get(f"{product}.{dataset}")
        raw_open_data_vers = open_data_versions.get(key)
        bytes_version = render_version(raw_bytes_version)
        open_data_vers = render_version(raw_open_data_vers)

        metadata_version = metadata_snapshot.current_versions.get(key, "")

        # A failed fetch is never "equal" to anything: two errors of the same type render to the
        # same string, which would otherwise compare equal and read as up to date.
        bytes_ok = not isinstance(raw_bytes_version, Exception)
        open_data_ok = not isinstance(raw_open_data_vers, Exception)

        up_to_date = Comparison(
            source_store=BYTES,
            source_version=raw_bytes_version
            if isinstance(raw_bytes_version, Exception)
            else bytes_version,
            dest_store=OPEN_DATA,
            dest_version=raw_open_data_vers
            if isinstance(raw_open_data_vers, Exception)
            else open_data_vers,
        ).same

        # Distributing can only close the gap when product-metadata already declares the
        # version that's on Bytes; otherwise the run republishes under the stale version.
        metadata_matches_bytes = False
        if bytes_ok:
            try:
                metadata_matches_bytes = FuzzyVersion(bytes_version).probably_equals(
                    FuzzyVersion(metadata_version)
                )
            except Exception:
                pass

        rows.append(
            {
                "product": product,
                "dataset": dataset,
                "destination_id": destination_id,
                "bytes_version": bytes_version,
                "metadata_version": metadata_version,
                "open_data_versions": open_data_vers,
                "up_to_date": up_to_date,
                "metadata_matches_bytes": metadata_matches_bytes,
                "bytes_version_known": bytes_ok and bool(bytes_version),
                "open_data_version_known": open_data_ok and bool(open_data_vers),
                "open_data_version_readable": metadata_snapshot.version_tag_in_description.get(
                    key, False
                ),
                "bytes_url": bytes_url,
                "open_data_url": open_data_url,
            }
        )
    df = pd.DataFrame(rows).set_index(["product", "dataset"]).sort_index()

    # Add product-level up-to-date flag
    # A product is up-to-date if ALL its datasets are up-to-date
    product_status = df.groupby("product")["up_to_date"].all()
    df["product_up_to_date"] = df.index.get_level_values("product").map(product_status)

    return df


def run():
    metadata_snapshot = get_metadata_snapshot()
    open_data_versions = get_open_data_versions(metadata_snapshot.keys)
    bytes_versions = get_bytes_versions(metadata_snapshot.keys)
    df = make_comparison_dataframe(
        metadata_snapshot, bytes_versions, open_data_versions
    )
    return sort_by_outdated_products(df)

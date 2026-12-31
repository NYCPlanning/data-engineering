import hashlib
from typing import NamedTuple

import pandas as pd
import streamlit as st

from dcpy.lifecycle import destination_versions
from dcpy.lifecycle.scripts import version_compare

REQUIRED_COLUMNS = (
    "destination_id",
    "bytes_version",
    "published_version",
    "open_data_versions",
    "up_to_date",
    "published_newer",
    "bytes_version_known",
    "open_data_version_known",
    "open_data_version_readable",
)
"""Every column this page reads. Part of the cache key below — see `_schema`."""


def _schema() -> str:
    """Fingerprint of the shapes the persisted caches hold.

    Streamlit keys a cached function on its *own* source, not on `version_compare`'s, so adding
    a column there would otherwise keep serving frames from the previous shape until someone
    remembered to bump a constant by hand. Deriving the key from the shapes themselves means it
    changes exactly when the stored value would no longer fit.
    """
    parts = REQUIRED_COLUMNS + version_compare.MetadataSnapshot._fields
    return hashlib.sha256("|".join(parts).encode()).hexdigest()[:12]


@st.cache_data(show_spinner=False, persist=True)
def _metadata_snapshot(schema: str):
    return version_compare.get_metadata_snapshot()


def get_metadata_snapshot():
    return _metadata_snapshot(_schema())


def get_open_data_versions(keys):
    return version_compare.get_open_data_versions(keys, live=False)


def get_bytes_versions(keys):
    return version_compare.get_bytes_versions(keys, live=False)


def get_published_versions(keys):
    return version_compare.get_published_versions(keys, live=False)


def compare(snapshot, bytes_versions, open_data_versions, published_versions):
    return version_compare.sort_by_outdated_products(
        version_compare.make_comparison_dataframe(
            snapshot, bytes_versions, open_data_versions, published_versions
        )
    )


def cache_status():
    """The version cache's state, or None when no cache is installed."""
    return destination_versions.index_status()


class OutdatedGroup(NamedTuple):
    """The datasets of one product needing attention, for a single destination."""

    product: str
    destination_id: str
    version: str
    """The product's newest published version: what distributing pushes."""
    ready: pd.DataFrame
    """Rows whose newest published version is newer than Open Data's (or Open Data's can't be
    read) — distributing pushes it."""
    blocked: pd.DataFrame
    """Rows with nothing published newer than Open Data — distributing would push the version
    it has already. Publish (or package) the newer version first."""


class NeedsAttention(NamedTuple):
    """Everything not confirmed up to date, split by what would actually fix it."""

    outdated: list[OutdatedGroup]
    """Open Data's version read cleanly, and it differs from Bytes' or a newer one is published.
    Distributing closes the gap where a newer one is published."""
    unconfirmed: list[OutdatedGroup]
    """No version could be read off Open Data, but the description carries the marker — so it has
    simply never been stamped (or a fetch failed). Distributing publishes it and makes it
    readable from then on."""
    no_version_tag: pd.DataFrame
    """The description carries no `Current version:` marker at all, so the published version can
    never be read back. Distributing changes nothing; this needs a product-metadata edit."""
    would_lose_version: pd.DataFrame
    """The Open Data page shows a version but product-metadata's description no longer carries the
    marker — so distributing would patch the weaker description over the live one and lose it.
    Drawn from every row, including up-to-date ones, which is exactly where the risk hides."""


def _groups(rows: pd.DataFrame) -> list[OutdatedGroup]:
    """Group into one distribute run each.

    Grouped by (product, destination_id) rather than by product alone: a distribute request
    intersects its `datasets` and `destination_ids` filters, so a group spanning several
    destination ids could match up-to-date pairings of the two and redistribute them.
    """
    return [
        OutdatedGroup(
            product=str(product),
            destination_id=str(destination_id),
            version=str(group["published_version"].iloc[0]),
            ready=group[group["published_newer"]],
            blocked=group[~group["published_newer"]],
        )
        for (product, destination_id), group in rows.groupby(
            ["product", "destination_id"]
        )
    ]


def needs_attention(versions: pd.DataFrame) -> NeedsAttention:
    """Bucket the not-up-to-date rows by what would fix them.

    An unread version is not the same as an old one: `open_data_nyc` recovers a version by
    grepping the Socrata description, so a blank means "couldn't read it", not "it's behind".
    """
    rows = versions[~versions["up_to_date"] | versions["published_newer"]].reset_index()

    missing = [column for column in REQUIRED_COLUMNS if column not in rows.columns]
    if missing:
        raise KeyError(
            f"Version data is missing {missing}. This usually means a cached frame predates a "
            "column being added — click 'Get versions' to clear the cache and refetch."
        )

    # A version we actually read wins over what metadata claims: a page may carry the marker
    # even where the metadata no longer does.
    comparable = rows["open_data_version_known"] & (
        rows["bytes_version_known"] | rows["published_newer"]
    )
    outdated = rows[comparable]
    unreadable = rows[~comparable]

    # Deliberately computed over every row rather than `rows`: a dataset can be perfectly up to
    # date and still be one distribution away from losing the version off its page.
    all_rows = versions.reset_index()
    return NeedsAttention(
        outdated=_groups(outdated),
        unconfirmed=_groups(unreadable[unreadable["open_data_version_readable"]]),
        no_version_tag=unreadable[~unreadable["open_data_version_readable"]],
        would_lose_version=all_rows[
            all_rows["open_data_version_known"]
            & ~all_rows["open_data_version_readable"]
        ],
    )

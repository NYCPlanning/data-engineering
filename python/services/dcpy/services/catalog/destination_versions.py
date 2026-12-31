"""Catalog rows for the `destination` and `published` domains, and the index that answers
dcpy.lifecycle.destination_versions from them.

`destination`: what's live on each of a product's destinations, from product metadata. `store` is
the destination's connector (its `type`, e.g. open_data, bytes), `key` the destination key
`product.dataset.destination_id`, details {product, dataset, destination_id, uid, url}.
Destinations of type `storage` aren't covered.

`published`: a product's published versions. `store` is the connector builds publish to, `key`
the product, details {product}.

A refresh asks each connector for its versions (`list_versions`). A store that lists one version
(Open Data: what's live) makes it latest; earlier ones stay, not latest, as a history of what was
live. A store that lists many makes latest the one the store itself states, when its connector
has `stated_latest_version(key)` and that returns a listed version (Bytes: the page's "Latest
Release"); else the newest by the product's version scheme (dcpy.lifecycle.versions,
product_versions), never the one seen last; none is latest when the scheme can't tell. A listing that comes back empty (e.g. an Open Data description without a
version) clears latest; one that fails leaves the rows alone.

`live` reads back what's recorded live on destinations, for comparing with their newest
distribution receipts (dcpy.lifecycle.distribute.live).
"""

from __future__ import annotations

import time
from collections.abc import Iterable, Sequence
from dataclasses import dataclass, field
from typing import Any

from dcpy.lifecycle import product_metadata, product_versions, versions
from dcpy.lifecycle.connector_registry import connectors
from dcpy.lifecycle.destination_versions import (
    IndexStatus,
    VersionRef,
    published_store,
)
from dcpy.lifecycle.distribute.live import Live
from dcpy.product_metadata.models.metadata.product import STORAGE_DESTINATION_TYPE
from dcpy.utils.logging import logger

from . import db

DESTINATION = "destination"
PUBLISHED = "published"

# details keys
PRODUCT = "product"
DATASET = "dataset"
DESTINATION_ID = "destination_id"
UID = "uid"
URL = "url"


@dataclass(frozen=True)
class Destination:
    store: str
    product: str
    dataset: str
    destination_id: str
    uid: str | None = None

    @property
    def key(self) -> str:
        return f"{self.product}.{self.dataset}.{self.destination_id}"


def destinations(
    metadata: Any = None, products: Iterable[str] | None = None
) -> list[Destination]:
    """Every non-storage destination of `products` (default all) in product metadata."""
    metadata = metadata or product_metadata.load(version="dummy")
    names = sorted(products) if products else list(metadata.metadata.products)
    found = []
    for name in names:
        try:
            product = metadata.product(name)
            datasets = product.get_datasets_by_id().values()
        except Exception as e:
            logger.warning(f"Catalog: can't read {name}'s product metadata: {e}")
            continue
        for ds in datasets:
            for dest in ds.destinations:
                if not dest.type or dest.type == STORAGE_DESTINATION_TYPE:
                    continue
                found.append(
                    Destination(
                        store=dest.type,
                        product=name,
                        dataset=ds.id,
                        destination_id=dest.id,
                        uid=(dest.custom or {}).get("four_four"),
                    )
                )
    return found


def pick_latest(product: str, listed: Sequence[str]) -> str | None:
    """The one version a single-version store lists; else the newest by the product's version
    scheme, or None when that can't be told."""
    if len(listed) == 1:
        return listed[0]
    if not listed:
        return None
    try:
        return versions.freshest(
            listed, key=product, scheme=product_versions.declared_scheme(product)
        )
    except (LookupError, ValueError) as e:
        logger.warning(f"Catalog: no latest version of {product} in {listed}: {e}")
        return None


def _stated_latest(connector: Any, key: str, listed: Sequence[str]) -> str | None:
    """The latest version the store states for `key`, if its connector says and it's listed."""
    stated = getattr(connector, "stated_latest_version", None)
    if stated is None:
        return None
    try:
        version = stated(key)
    except Exception as e:
        logger.warning(f"Catalog: can't read the stated latest version of {key}: {e}")
        return None
    return version if version in listed else None


def _listed(connector: Any, key: str) -> list[str]:
    return list(dict.fromkeys(v for v in connector.list_versions(key) if v))


def _page_url(connector: Any, key: str) -> str | None:
    get_page_url = getattr(connector, "get_page_url", None)
    if get_page_url is None:
        return None
    try:
        return get_page_url(key)
    except Exception:
        return None


@dataclass
class RefreshResult:
    counts: db.WriteCounts = field(default_factory=db.WriteCounts)
    listed: int = 0
    errors: list[str] = field(default_factory=list)
    seconds: float = 0.0


def _listing(
    dest: Destination,
) -> tuple[list[db.VersionRow], tuple[str, str, str], str | None]:
    connector: Any = connectors[dest.store]
    listed = _listed(connector, dest.key)
    details = {
        PRODUCT: dest.product,
        DATASET: dest.dataset,
        DESTINATION_ID: dest.destination_id,
        UID: dest.uid,
        URL: _page_url(connector, dest.key),
    }
    latest = _stated_latest(connector, dest.key, listed) or pick_latest(
        dest.product, listed
    )
    rows = [
        db.VersionRow(
            domain=DESTINATION,
            store=dest.store,
            key=dest.key,
            version=v,
            is_latest=v == latest,
            details=dict(details),
        )
        for v in listed
    ]
    return rows, (DESTINATION, dest.store, dest.key), latest


def record_destinations(
    dests: Iterable[Destination], *, conn_url: str | None = None
) -> RefreshResult:
    """List each destination's versions from its connector and record them."""
    start = time.monotonic()
    result = RefreshResult()
    rows: list[db.VersionRow] = []
    latest: dict[tuple[str, str, str], str | None] = {}
    for dest in dests:
        try:
            listed, key, version = _listing(dest)
        except Exception as e:
            result.errors.append(f"{dest.store} {dest.key}: {type(e).__name__}: {e}")
            logger.warning(f"Catalog: can't list {result.errors[-1]}")
            continue
        rows += listed
        latest[key] = version
        result.listed += 1
    result.counts = db.record_listings(rows, latest, conn_url=conn_url)
    result.seconds = time.monotonic() - start
    return result


def refresh_destinations(
    products: Iterable[str] | None = None,
    *,
    metadata: Any = None,
    conn_url: str | None = None,
) -> RefreshResult:
    """Record what's live on every destination of `products` (default all)."""
    result = record_destinations(destinations(metadata, products), conn_url=conn_url)
    _log(DESTINATION, result)
    return result


def refresh_published(
    products: Iterable[str] | None = None,
    *,
    metadata: Any = None,
    store: str | None = None,
    conn_url: str | None = None,
) -> RefreshResult:
    """Record the published versions of `products` (default every product in product metadata)
    from `store` (default the connector builds publish to)."""
    start = time.monotonic()
    store = store or published_store()
    connector: Any = connectors[store]
    if products is None:
        metadata = metadata or product_metadata.load(version="dummy")
        products = list(metadata.metadata.products)
    result = RefreshResult()
    rows: list[db.VersionRow] = []
    latest: dict[tuple[str, str, str], str | None] = {}
    for product in sorted(products):
        try:
            listed = _listed(connector, product)
        except Exception as e:
            result.errors.append(f"{store} {product}: {type(e).__name__}: {e}")
            logger.warning(f"Catalog: can't list {result.errors[-1]}")
            continue
        version = pick_latest(product, listed)
        rows += [
            db.VersionRow(
                domain=PUBLISHED,
                store=store,
                key=product,
                version=v,
                is_latest=v == version,
                details={PRODUCT: product},
            )
            for v in listed
        ]
        latest[(PUBLISHED, store, product)] = version
        result.listed += 1
    result.counts = db.record_listings(rows, latest, conn_url=conn_url)
    result.seconds = time.monotonic() - start
    _log(PUBLISHED, result)
    return result


def _log(domain: str, result: RefreshResult) -> None:
    c = result.counts
    logger.info(
        f"Catalog: {domain}: {result.listed} listed, {c.added} added, {c.updated} updated, "
        f"{c.unchanged} unchanged, {len(result.errors)} error(s), {result.seconds:.1f}s"
    )


def refresh(
    products: Iterable[str] | None = None, *, conn_url: str | None = None
) -> dict[str, RefreshResult]:
    """Both domains: what the nightly job and `catalog refresh-destinations` run."""
    products = list(products) if products else None
    metadata = product_metadata.load(version="dummy")
    return {
        DESTINATION: refresh_destinations(
            products, metadata=metadata, conn_url=conn_url
        ),
        PUBLISHED: refresh_published(products, metadata=metadata, conn_url=conn_url),
    }


## Reads: dcpy.lifecycle.destination_versions.DestinationVersionIndex


def _matches(row: db.VersionRow, ref: VersionRef) -> bool:
    d = row.details
    if d.get(PRODUCT) != ref.product:
        return False
    # a published row (no dataset) is every dataset's
    if ref.dataset and d.get(DATASET) not in (None, ref.dataset):
        return False
    if ref.destination_id and d.get(DESTINATION_ID) != ref.destination_id:
        return False
    return True


def latest_from_rows(
    rows: Sequence[db.VersionRow], refs: Sequence[VersionRef]
) -> list[str | None]:
    """Each ref's latest version among `rows` (latest rows of one store), or None when no row
    matches or matching rows disagree (two destinations of the dataset on different versions)."""
    results: list[str | None] = []
    for ref in refs:
        found = {r.version for r in rows if r.is_latest and _matches(r, ref)}
        results.append(found.pop() if len(found) == 1 else None)
    return results


class CatalogDestinationIndex:
    """Answers from the catalog's latest `destination` and `published` rows. Nothing when the
    catalog isn't configured or reachable: lifecycle lists the store live."""

    def __init__(self, conn_url: str | None = None):
        self._conn_url = conn_url

    def latest(self, store: str, refs: Sequence[VersionRef]) -> list[str | None]:
        if not refs or not (self._conn_url or db.is_configured()):
            return [None] * len(refs)
        try:
            rows = db.query(
                [DESTINATION, PUBLISHED],
                store=store,
                latest_only=True,
                products=sorted({r.product for r in refs}),
                conn_url=self._conn_url,
            )
        except Exception as e:
            logger.warning(f"Catalog unavailable, listing {store} instead: {e}")
            return [None] * len(refs)
        return latest_from_rows(rows, refs)

    def status(self) -> IndexStatus:
        if not (self._conn_url or db.is_configured()):
            return IndexStatus(configured=False)
        return IndexStatus(
            configured=True,
            refreshed_at=db.last_refreshed(
                [DESTINATION, PUBLISHED], conn_url=self._conn_url
            ),
        )


def live(
    store: str, keys: Iterable[str], *, conn_url: str | None = None
) -> dict[str, Live]:
    """{destination key: what the catalog last recorded live there} for `keys` in `store`.
    A key the catalog has no rows for is left out; one whose last listing was empty has
    version None. Raises when the catalog can't be queried."""
    wanted = set(keys)
    if not wanted:
        return {}
    rows = [
        r
        for r in db.query(
            DESTINATION, store=store, keys=sorted(wanted), conn_url=conn_url
        )
        if r.key in wanted
    ]
    found: dict[str, Live] = {}
    for key in sorted({r.key for r in rows}):
        of_key = [r for r in rows if r.key == key]
        latest = next((r for r in of_key if r.is_latest), None)
        row = latest or of_key[0]  # every row of a key has the same details
        found[key] = Live(
            version=latest.version if latest else None,
            url=row.details.get(URL),
            as_of=max((r.refreshed_at for r in of_key if r.refreshed_at), default=None),
        )
    return found


# The `dcpy.lifecycle.destination_version_indexes` entry point.
index = CatalogDestinationIndex()

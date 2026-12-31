"""Which version of a product's dataset a store has: what's live on a destination (e.g. Open Data,
Bytes), or what's published, and whether two stores agree.

Listing a destination live takes a network call per dataset, minutes for every product. An
installed package can answer from a cache instead, through the
`dcpy.lifecycle.destination_version_indexes` entry point group (dcpy-services' version catalog,
when it's configured):

    [project.entry-points."dcpy.lifecycle.destination_version_indexes"]
    catalog = "my.package.module:index"

An index is a DestinationVersionIndex. Whatever it can't answer (None) is listed live from the
store's connector, and so is everything when none is installed or it raises, so an index can make
a lookup faster but never changes what it finds, other than by being stale. A caller that
wants only the cache passes `live=False` to `latest_versions`: what no index answers comes back
as `NotCached`.

A store is a connector's registry name. For a destination, its product metadata `type` (e.g.
`open_data`, `bytes`); for published versions, the connector builds publish to. A published
version is the product's, so it applies to every dataset of the product.
"""

from __future__ import annotations

import re
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from importlib.metadata import entry_points
from typing import Any, Protocol

from dateutil.parser import parse as dateutil_parse

from dcpy.lifecycle import config, versions
from dcpy.lifecycle.connector_registry import connectors
from dcpy.utils.logging import logger

ENTRY_POINT_GROUP = "dcpy.lifecycle.destination_version_indexes"


@dataclass(frozen=True)
class VersionRef:
    """What to look a version up for. Without `dataset`, the product's (published) version;
    without `destination_id`, any destination of the dataset in the store."""

    product: str
    dataset: str | None = None
    destination_id: str | None = None

    @property
    def key(self) -> str:
        """The key the store's connector takes: product[.dataset[.destination_id]]."""
        return ".".join(
            p for p in (self.product, self.dataset, self.destination_id) if p
        )


class NotCached(LookupError):
    """No index has an answer, and the caller asked not to list the store live."""


@dataclass(frozen=True)
class IndexStatus:
    configured: bool
    """Whether the index has a cache to read at all."""
    refreshed_at: datetime | None = None
    """When the cache was last refreshed; None when it's off or empty."""


class DestinationVersionIndex(Protocol):
    def latest(self, store: str, refs: Sequence[VersionRef]) -> list[str | None]:
        """One result per ref, in order: the latest version in `store`, or None where the index
        can't answer, and the store is listed live."""
        ...

    # An index may also define `status() -> IndexStatus`, which `index_status` reports.


def published_store() -> str:
    """The store published versions are read from: the connector builds publish to."""
    return config.connector_name("builds", "default_published_connector")


def ref_for(
    store: str, product: str, dataset: str, destination_id: str | None = None
) -> VersionRef:
    """The ref to look `product.dataset` up by in `store`: published versions are per product."""
    if store == published_store():
        return VersionRef(product)
    return VersionRef(product, dataset, destination_id)


# Loaded on first use. Tests replace it.
_indexes: list[tuple[str, DestinationVersionIndex]] | None = None


def indexes() -> list[tuple[str, DestinationVersionIndex]]:
    global _indexes
    if _indexes is None:
        found = []
        for ep in entry_points(group=ENTRY_POINT_GROUP):
            try:
                found.append((ep.name, ep.load()))
            except Exception as e:
                logger.warning(
                    f"Couldn't load destination version index {ep.name}: {e}"
                )
        _indexes = found
    return _indexes


def _from_indexes(store: str, refs: Sequence[VersionRef]) -> list[str | None]:
    answers: list[str | None] = [None] * len(refs)
    for name, index in indexes():
        todo = [i for i, a in enumerate(answers) if a is None]
        if not todo:
            break
        try:
            found = index.latest(store, [refs[i] for i in todo])
        except Exception as e:
            logger.warning(f"Destination version index {name} failed for {store}: {e}")
            continue
        for i, version in zip(todo, found, strict=True):
            answers[i] = version
    return answers


def index_status() -> IndexStatus | None:
    """The first installed index's status; None when no index is installed or can say."""
    for name, index in indexes():
        status = getattr(index, "status", None)
        if status is None:
            continue
        try:
            return status()
        except Exception as e:
            logger.warning(f"Destination version index {name} status failed: {e}")
            return IndexStatus(configured=True)
    return None


def _live(store: str, ref: VersionRef) -> str:
    connector: Any = connectors[store]
    if store == published_store():
        # The connector's own latest is the highest by name, which puts 26v9 after 26v10.
        found = newest(ref.product, connector.list_versions(ref.key))
        if found is None:
            raise LookupError(f"{ref.product} has no published version in its scheme")
        return found
    return connector.get_latest_version(ref.key)


def newest(product: str, listed: Sequence[str]) -> str | None:
    """The newest of `listed` by `product`'s version order (its version_scheme's, or any
    registered one's when it declares none); versions outside it are skipped. None when
    none is in it."""
    from dcpy.lifecycle import product_versions

    versioning = product_versions.versioning(product)
    parsed = [(versioning.parse(v), v) for v in listed if versioning.in_scheme(v)]
    return max(parsed)[1] if parsed else None


def newest_published(product: str) -> str | None:
    """`product`'s newest published version: what packaging and distributing default to.
    None when it has none, or it can't be read."""
    ref = VersionRef(product)
    found = latest_versions(published_store(), [ref])[ref]
    if isinstance(found, Exception):
        logger.info(f"No newest published version of {product}: {found}")
        return None
    return found


def latest_versions(
    store: str, refs: Sequence[VersionRef], *, use_index: bool = True, live: bool = True
) -> dict[VersionRef, str | Exception]:
    """The latest version in `store` for each ref: from an index where one answers, else listed
    live. A live listing that fails is returned as its exception, not raised. With `live=False`
    nothing is listed: a ref no index answers is a `NotCached`."""
    refs = list(dict.fromkeys(refs))
    indexed = _from_indexes(store, refs) if use_index else [None] * len(refs)
    found: dict[VersionRef, str | Exception] = {}
    for ref, version in zip(refs, indexed, strict=True):
        if version is not None:
            found[ref] = version
            continue
        if not live:
            found[ref] = NotCached(f"{ref.key} isn't in the version cache")
            continue
        try:
            found[ref] = _live(store, ref)
        except Exception as e:
            found[ref] = e
    answered = sum(1 for v in indexed if v is not None)
    logger.info(
        f"{store}: {answered} of {len(refs)} version(s) from an index, the rest "
        f"{'listed live' if live else 'not cached'}"
    )
    return found


@dataclass(frozen=True)
class Comparison:
    source_store: str
    source_version: str | Exception
    dest_store: str
    dest_version: str | Exception

    @property
    def same(self) -> bool:
        """Whether both are known and probably the same version (FuzzyVersion). A failed or
        empty lookup is never the same as anything."""
        if isinstance(self.source_version, Exception) or isinstance(
            self.dest_version, Exception
        ):
            return False
        try:
            return FuzzyVersion(self.source_version).probably_equals(
                FuzzyVersion(self.dest_version)
            )
        except Exception:
            return False

    @property
    def source_newer(self) -> bool:
        """Whether the source is probably on a later version than the destination: both known
        and not the same, and the source orders after it, by version order where both parse,
        else by their FuzzyVersion month. False when that can't be told."""
        source, dest = self.source_version, self.dest_version
        if isinstance(source, Exception) or isinstance(dest, Exception):
            return False
        if not (source and dest) or self.same:
            return False
        try:
            return versions.parse(source) > versions.parse(dest)
        except Exception:  # unparseable, or schemes that don't order against each other
            pass
        months = FuzzyVersion(source).normalized, FuzzyVersion(dest).normalized
        if all(re.fullmatch(r"\d{6}", m) for m in months):
            return months[0] > months[1]
        return False


def compare(
    product: str,
    dataset: str,
    source_store: str,
    dest_store: str,
    *,
    dest_destination_id: str | None = None,
) -> Comparison:
    """Is `dest_store` (e.g. open_data) on the same version of `product.dataset` as
    `source_store` (e.g. bytes, or the published store)? `dest_destination_id` picks one of the
    dataset's destinations in `dest_store`, which connectors keyed by destination need."""
    source = ref_for(source_store, product, dataset)
    dest = ref_for(dest_store, product, dataset, dest_destination_id)
    return Comparison(
        source_store=source_store,
        source_version=latest_versions(source_store, [source])[source],
        dest_store=dest_store,
        dest_version=latest_versions(dest_store, [dest])[dest],
    )


class FuzzyVersion:
    """A version string that supports fuzzy comparison including with various date formats."""

    def __init__(self, version_string):
        self.original = version_string
        self.normalized = self._normalize() if version_string else version_string

    def probably_equals(self, other: "str | FuzzyVersion"):
        fuzzy_other = FuzzyVersion(other) if isinstance(other, str) else other

        if not (self.normalized and fuzzy_other.normalized):
            return False

        return self.normalized == fuzzy_other.normalized

    def _normalize(self):
        """
        Convert various date formats to a standardized form (YYYYMM).

        Returns:
            str: Normalized version string in YYYYMM format, or original if no pattern matches
        """
        if not self.original:
            return self.original

        version = self.original.lower().strip()

        # Handle quarter notation (e.g., "25q1", "24Q2")
        quarter_match = re.match(r"^(\d{2})q([1-4])$", version)
        if quarter_match:
            year_suffix = quarter_match.group(1)
            quarter = int(quarter_match.group(2))
            # Convert 2-digit year to 4-digit (assuming 20XX)
            year = 2000 + int(year_suffix)
            # Quarter to month mapping: Q1=March, Q2=June, Q3=September, Q4=December
            month = quarter * 3
            return f"{year:04d}{month:02d}"

        # Handle YYYYMMDD format
        if re.match(r"^\d{8}$", version):
            return version[:6]  # Take first 6 digits (YYYYMM)

        # Handle YYYYMM format (already in target format)
        if re.match(r"^\d{6}$", version):
            return version

        # Handle month name + year using dateutil, but be selective
        # Only try to parse if it contains month names or reasonable date patterns
        if any(
            month in version
            for month in [
                "january",
                "february",
                "march",
                "april",
                "may",
                "june",
                "july",
                "august",
                "september",
                "october",
                "november",
                "december",
                "jan",
                "feb",
                "mar",
                "apr",
                "may",
                "jun",
                "jul",
                "aug",
                "sep",
                "oct",
                "nov",
                "dec",
            ]
        ):
            try:
                parsed_date = dateutil_parse(
                    version, fuzzy=True, default=datetime(2000, 1, 1)
                )
                # Only return if the parsed date seems reasonable (not the default year)
                if parsed_date.year >= 2000:
                    return f"{parsed_date.year:04d}{parsed_date.month:02d}"
            except (ValueError, TypeError):
                pass

        # Return original if no pattern matches
        return version

    def __str__(self):
        return self.original or ""

    def __repr__(self):
        return f"FuzzyVersion({self.original!r})"

    def __eq__(self, other):
        """Strict equality - delegates to probably_equals for fuzzy comparison."""
        if isinstance(other, FuzzyVersion):
            return self.original == other.original
        return False

    def __hash__(self):
        return hash(self.original)

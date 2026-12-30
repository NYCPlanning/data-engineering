"""Is the version live on a destination the one we last pushed there?

Receipts (dcpy.lifecycle.stores.packages) record every push, so the newest one for a dataset and
destination says which version should be live. A destination that holds one version and states
it (Open Data: the description's "Current version") can be compared with that receipt: a
difference means someone edited or published outside our pushes, or a push half-failed.

Where the live version comes from is the caller's: e.g. the version catalog's `destination` rows
(dcpy.services.catalog.destination_versions.live). This module picks the receipt and compares.

A destination type joins by being listed in LIVE_CHECKED, with whether a receipt counts only when
its push published (Open Data: an unpublished revision changes nothing live).
"""

from __future__ import annotations

import re
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from typing import Protocol

from dcpy.lifecycle import products
from dcpy.lifecycle.destination_versions import FuzzyVersion
from dcpy.lifecycle.stores import packages
from dcpy.lifecycle.stores.models import LAYOUT
from dcpy.utils.logging import logger


@dataclass(frozen=True)
class LiveChecked:
    """A destination type whose live version can be read and compared with receipts."""

    # Only a push that published changes what's live.
    published_only: bool


LIVE_CHECKED: dict[str, LiveChecked] = {"open_data": LiveChecked(published_only=True)}


def is_live_checked(destination_type: str | None) -> bool:
    return destination_type in LIVE_CHECKED


def counts_as_live(receipt: packages.Receipt) -> bool:
    """Whether the receipt's push changed what's live on its destination."""
    rule = LIVE_CHECKED.get(receipt.destination_type)
    return not (rule and rule.published_only and not receipt.publish)


class ReceiptStorage(Protocol):
    """What reading receipts needs from the published store's storage."""

    def exists(self, key: str) -> bool: ...

    def get_subfolders(self, prefix: str) -> list[str]: ...

    def list_files(self, prefix: str = "") -> Iterable[tuple[str, datetime | None]]: ...

    def read_bytes(self, key: str) -> bytes: ...


_RECEIPT_FILE = re.compile(r"^\d{8}T\d{6}Z\.json$")


def newest_receipts(
    product: str,
    wanted: Iterable[tuple[str, str]] | None = None,
    *,
    storage: ReceiptStorage | None = None,
) -> dict[tuple[str, str], packages.Receipt]:
    """{(dataset, destination_id): the newest receipt that changed what's live there}, across
    every version of `product`, for the `wanted` (dataset, destination_id) pairs (default all).
    Receipts are read newest first, by their file name's time, until one counts."""
    store = storage or packages.storage()
    wanted_set = set(wanted) if wanted is not None else None
    name = products.publishing_name(product)
    candidates: dict[tuple[str, str], list[tuple[str, str]]] = {}
    for version, dataset, destination in LAYOUT.list_receipts(name, store):
        pair = (dataset, destination)
        if wanted_set is not None and pair not in wanted_set:
            continue
        folder = LAYOUT.receipts_path(name, version, dataset, destination)
        for key, _ in store.list_files(folder):
            file_name = key.rsplit("/", 1)[-1]
            if _RECEIPT_FILE.match(file_name):
                candidates.setdefault(pair, []).append((file_name, key))

    newest: dict[tuple[str, str], packages.Receipt] = {}
    for pair, files in candidates.items():
        for _, key in sorted(files, reverse=True):
            try:
                receipt = packages.Receipt.model_validate_json(store.read_bytes(key))
            except Exception as e:
                logger.warning(f"Can't read receipt {key}: {e}")
                continue
            if counts_as_live(receipt):
                newest[pair] = receipt
                break
    return newest


@dataclass(frozen=True)
class Live:
    """What a destination has live. `version` None: it states none (e.g. an Open Data
    description without its "Current version")."""

    version: str | None
    url: str | None = None
    as_of: datetime | None = None


@dataclass(frozen=True)
class LiveUnknown:
    """The live version couldn't be read, e.g. the catalog is unset or unreachable."""

    reason: str


class Outcome(StrEnum):
    MATCH = "match"
    MISMATCH = "mismatch"
    NO_RECEIPT = "no_receipt"
    UNKNOWN = "unknown"


@dataclass(frozen=True)
class LiveCheck:
    outcome: Outcome
    note: str
    live: Live | None = None
    receipt: packages.Receipt | None = None

    @property
    def passed(self) -> bool:
        """Only a known difference fails; no receipt or an unknown live version doesn't."""
        return self.outcome != Outcome.MISMATCH


def same_version(a: str, b: str) -> bool:
    return a == b or FuzzyVersion(a).probably_equals(FuzzyVersion(b))


def compare(receipt: packages.Receipt | None, live: Live | LiveUnknown) -> LiveCheck:
    """The live version against the newest receipt's."""
    if receipt is None:
        return LiveCheck(
            Outcome.NO_RECEIPT,
            "No receipt: nothing has been pushed here that changed what's live.",
            live=live if isinstance(live, Live) else None,
        )
    if isinstance(live, LiveUnknown):
        return LiveCheck(Outcome.UNKNOWN, live.reason, receipt=receipt)
    if not live.version:
        return LiveCheck(
            Outcome.UNKNOWN,
            "The destination states no version.",
            live=live,
            receipt=receipt,
        )
    if same_version(live.version, receipt.version):
        return LiveCheck(
            Outcome.MATCH,
            f"{live.version} is live, as last pushed.",
            live=live,
            receipt=receipt,
        )
    return LiveCheck(
        Outcome.MISMATCH,
        f"{live.version} is live, but the last push was {receipt.version}: edited or "
        "published outside our pushes, or a push half-failed.",
        live=live,
        receipt=receipt,
    )

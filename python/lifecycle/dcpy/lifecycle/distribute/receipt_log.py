"""Every distribution receipt, newest first: what has gone out to destinations.

Distribute writes a receipt after each successful push (dcpy.lifecycle.stores.packages); a
failed push leaves none, so this is the pushes that landed.
"""

from __future__ import annotations

from collections.abc import Iterable

from dcpy.lifecycle import products
from dcpy.lifecycle.distribute.live import _RECEIPT_FILE, ReceiptStorage
from dcpy.lifecycle.stores import packages
from dcpy.lifecycle.stores.models import LAYOUT
from dcpy.utils.logging import logger


def recent_receipts(
    product_names: Iterable[str],
    *,
    limit: int = 100,
    storage: ReceiptStorage | None = None,
) -> list[packages.Receipt]:
    """The `limit` newest receipts of `product_names`, newest push first. Files are ordered by
    their names' times before any is read, so only `limit` are downloaded."""
    store = storage or packages.storage()
    files: list[tuple[str, str]] = []
    for product in product_names:
        name = products.publishing_name(product)
        for version, dataset, destination in LAYOUT.list_receipts(name, store):
            folder = LAYOUT.receipts_path(name, version, dataset, destination)
            for key, _ in store.list_files(folder):
                file_name = key.rsplit("/", 1)[-1]
                if _RECEIPT_FILE.match(file_name):
                    files.append((file_name, key))
    receipts = []
    for _, key in sorted(files, reverse=True)[:limit]:
        try:
            receipts.append(packages.Receipt.model_validate_json(store.read_bytes(key)))
        except Exception as e:
            logger.warning(f"Can't read receipt {key}: {e}")
    return sorted(receipts, key=lambda r: r.pushed_at, reverse=True)

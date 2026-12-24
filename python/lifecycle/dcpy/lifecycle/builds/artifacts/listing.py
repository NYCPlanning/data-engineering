"""What a product has in the publishing stores: its builds, drafts and published versions, its
datasets' packages and their distribution receipts, for mirroring them somewhere else (e.g. as an
orchestrator's partitions).

Listing reads the stores; there's no catalog of builds yet. `listed_since` lists a batch of
products per call, round-robin, so a frequent caller doesn't list every product every time."""

import json
import time
from dataclasses import dataclass, field

from dcpy.lifecycle import products
from dcpy.lifecycle.builds import connector
from dcpy.lifecycle.stores import packages
from dcpy.lifecycle.stores.models import LAYOUT


@dataclass(frozen=True)
class ProductArtifacts:
    product: str
    builds: list[str] = field(default_factory=list)  # build ids
    drafts: list[tuple[str, str]] = field(default_factory=list)  # (version, revision)
    published: list[str] = field(default_factory=list)  # versions
    packages: list[tuple[str, str]] = field(default_factory=list)  # (version, dataset)
    # (version, dataset, destination), once however many times it was pushed
    receipts: list[tuple[str, str, str]] = field(default_factory=list)


def list_published(product: str) -> list[str]:
    """`product`'s published versions."""
    published = connector.get_published_default_connector()
    return sorted(
        v
        for v in LAYOUT.list_published(
            products.publishing_name(product), published.storage
        )
        if v != "latest"
    )


def list_product(product: str) -> ProductArtifacts:
    name = products.publishing_name(product)
    builds = connector.get_builds_default_connector()
    drafts = connector.get_drafts_default_connector()
    published = connector.get_published_default_connector()
    return ProductArtifacts(
        product=product,
        builds=sorted(LAYOUT.list_builds(name, builds.storage)),
        drafts=sorted(LAYOUT.list_drafts(name, drafts.storage)),
        published=list_published(product),
        packages=sorted(packages.list_packages(product, published.storage)),
        receipts=sorted(LAYOUT.list_receipts(name, published.storage)),
    )


@dataclass(frozen=True)
class ListedSince:
    listed: list[ProductArtifacts]
    cursor: str


def listed_since(
    product_names: list[str],
    cursor: str | None,
    batch_size: int = 10,
    budget_seconds: float | None = None,
) -> ListedSince:
    """The next `batch_size` products after the cursor's, listed, and the cursor to pass
    next time. Starts over at the first product after the last. With `budget_seconds`, stops
    early once listing has taken that long (after at least one product), so a slow store
    doesn't hold a caller past its own time limit."""
    names = sorted(product_names)
    if not names:
        return ListedSince([], json.dumps({"next": 0}))
    start = json.loads(cursor)["next"] if cursor else 0
    start = start if 0 <= start < len(names) else 0
    started = time.monotonic()
    listed = []
    for name in names[start : start + batch_size]:
        listed.append(list_product(name))
        if budget_seconds is not None and time.monotonic() - started >= budget_seconds:
            break
    following = start + len(listed)
    return ListedSince(
        listed, json.dumps({"next": following if following < len(names) else 0})
    )

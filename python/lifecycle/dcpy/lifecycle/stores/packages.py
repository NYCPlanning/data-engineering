"""Dataset packages and distribution receipts in the published store (see PublishingLayout).

A dataset's package at a version is one folder, and `package_key` says which:

- a product whose recipe has a `package` section (products.package_datasets) packages in the
  build, and publish copies the packages with the rest: `{version}/published/package/{dataset}/`.
- any other product's packages are made from BYTES after publish (the stopgap,
  dcpy.lifecycle.package.dataset_packages): `{version}/packages/{dataset}/`.

Which one is the product's current recipe's call, so a version published before its recipe
gained a package section has no package until one is made for it.

A package is kept, like a published version: once written it isn't rewritten. Writing the same
package again is skipped; a different one is refused, and a fix is a patch version. Every push
of a package to a destination leaves a receipt, so pushing again leaves another."""

import filecmp
from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory

from pydantic import BaseModel

from dcpy.connectors.hybrid_pathed_storage import (
    ObjectExistsError,
    PathedStorageConnector,
)
from dcpy.lifecycle import config, products
from dcpy.lifecycle.connector_registry import connectors
from dcpy.lifecycle.stores.models import LAYOUT, Lister
from dcpy.utils.logging import logger


def storage() -> PathedStorageConnector:
    """The published store's storage: packages and receipts sit beside published versions."""
    name = config.connector_name("builds", "default_published_connector")
    return connectors.versioned[name].storage  # type: ignore[attr-defined]


def packages_in_build(product: str) -> bool:
    """Whether the product's build makes its packages (its recipe has a `package` section),
    so they're published with each version, rather than made from BYTES."""
    return bool(products.package_datasets(product))


def package_key(product: str, version: str, dataset: str) -> str:
    """The folder of `dataset`'s package at `version`, what distribute reads: the published
    version's `package/{dataset}` for a product that packages in the build, else the package
    made from BYTES."""
    name = products.publishing_name(product)
    if packages_in_build(product):
        return LAYOUT.published_package_path(name, version, dataset)
    return LAYOUT.package_path(name, version, dataset)


def list_packages(product: str, store: Lister) -> list[tuple[str, str]]:
    """(version, dataset) of every package of `product`, where package_key puts them."""
    name = products.publishing_name(product)
    if packages_in_build(product):
        return LAYOUT.list_published_packages(name, store)
    return LAYOUT.list_packages(name, store)


def published_packages(product: str, version: str) -> dict[str, str]:
    """{dataset: key} of the packages published with `version`, for each dataset the
    product's recipe packages; empty for a product that doesn't package in the build."""
    datasets = products.package_datasets(product)
    if not datasets:
        return {}
    name = products.publishing_name(product)
    store = storage()
    root = LAYOUT.published_packages_root(name, version)
    found = set(store.get_subfolders(root)) if store.exists(root) else set()
    return {
        d: LAYOUT.published_package_path(name, version, d)
        for d in datasets
        if d in found
    }


def _relative_files(root: Path) -> set[str]:
    return {str(p.relative_to(root)) for p in root.rglob("*") if p.is_file()}


def differences(new: Path, existing: Path, names_only: set[str] = set()) -> list[str]:
    """Files that differ between two package folders: missing from either, or with other
    contents. Files in `names_only` are compared by name: packaging generates them, so their
    bytes differ every time (e.g. an xlsx's timestamps)."""
    new_files, existing_files = _relative_files(new), _relative_files(existing)
    differ = sorted(new_files ^ existing_files)
    for f in sorted(new_files & existing_files):
        if f not in names_only and not filecmp.cmp(
            new / f, existing / f, shallow=False
        ):
            differ.append(f)
    return differ


def push_package(
    product: str,
    version: str,
    dataset: str,
    package_path: Path,
    *,
    generated: set[str] = set(),
) -> tuple[str, bool]:
    """Write a local package folder as the dataset's package at `version`: its key, and
    whether it was written. A package already there with the same files is left as is; one
    with different files raises ObjectExistsError. `generated` names files packaging makes
    itself (see `differences`). Only for packages made after publish: a product that packages
    in the build is refused, since its packages are part of the published version."""
    if packages_in_build(product):
        raise ValueError(
            f"{product} packages in its build (its recipe's package section): its packages "
            f"are published with the version, at {package_key(product, version, dataset)}"
        )
    key = package_key(product, version, dataset)
    store = storage()
    if store.exists(key):
        with TemporaryDirectory() as tmp:
            existing = Path(tmp) / dataset
            store.pull(key, existing)
            differ = differences(package_path, existing, generated)
        if differ:
            raise ObjectExistsError(
                f"{product}.{dataset} is already packaged at {version}, with other files "
                f"({', '.join(differ[:10])}). Packages are kept: package a patch version."
            )
        logger.info(f"{key} is already packaged with the same files: skipping")
        return key, False
    store.push(key, filepath=package_path)
    logger.info(f"Packaged {product}.{dataset} at {version}: {key}")
    return key, True


def pull_package(product: str, version: str, dataset: str, destination: Path) -> Path:
    """Download the dataset's package at `version` into `destination`."""
    key = package_key(product, version, dataset)
    store = storage()
    if not store.exists(key):
        raise FileNotFoundError(
            f"No package of {product}.{dataset} at {version} ({key}): package it first, "
            "or for a product that packages in its build, publish the version."
        )
    store.pull(key, destination)
    return destination


class Receipt(BaseModel, extra="forbid"):
    """A push of a dataset's package to one destination."""

    product: str
    version: str
    dataset: str
    destination_id: str
    destination_type: str
    pushed_at: datetime
    package: str  # the package's key in the published store
    files: list[str]  # the package's files, relative to it
    publish: bool
    metadata_only: bool
    result_summary: str | None = None
    result_details: str | None = None


def write_receipt(receipt: Receipt) -> str:
    """Write the receipt next to its version's others: its key."""
    key = LAYOUT.receipt_path(
        products.publishing_name(receipt.product),
        receipt.version,
        receipt.dataset,
        receipt.destination_id,
        receipt.pushed_at.astimezone(timezone.utc),
    )
    with TemporaryDirectory() as tmp:
        path = Path(tmp) / "receipt.json"
        path.write_text(receipt.model_dump_json(indent=2))
        storage().push(key, filepath=path)
    logger.info(f"Receipt: {key}")
    return key


def files(package_path: Path) -> list[str]:
    """A local package's files, relative to it."""
    return sorted(_relative_files(package_path))


def now() -> datetime:
    return datetime.now(timezone.utc)

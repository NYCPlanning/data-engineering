"""Dataset packages and distribution receipts in the published store (see PublishingLayout).

A dataset's package at a version is one folder, and the stored version says which
(`package_key`):

- a version published with its build's packages (a recipe `package` section) holds them:
  `{version}/published/package/{dataset}/`, copied by promote and publish with the rest.
- otherwise, the package made from BYTES after publish (the stopgap,
  dcpy.lifecycle.package.dataset_packages): `{version}/packages/{dataset}/`.

The recipe as it is today never decides where a stored version's package is.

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


def published_packages(
    product: str, version: str, store: Lister | None = None
) -> dict[str, str]:
    """{dataset: key} of the packages a published version holds (`published/package/`), from
    one listing; empty for a version published without its build's packages."""
    name = products.publishing_name(product)
    store = store or storage()
    root = LAYOUT.published_packages_root(name, version)
    return {
        d: LAYOUT.published_package_path(name, version, d)
        for d in sorted(store.get_subfolders(root))
    }


def package_key(product: str, version: str, dataset: str) -> str:
    """The folder of `dataset`'s package at `version`, what distribute reads: the published
    version's `package/{dataset}` when the version holds it, else the package made from BYTES
    (which may not exist yet)."""
    published = published_packages(product, version)
    if dataset in published:
        return published[dataset]
    return LAYOUT.package_path(products.publishing_name(product), version, dataset)


def list_packages(product: str, store: Lister) -> list[tuple[str, str]]:
    """(version, dataset) of every package of `product`: those published with a version (one
    listing per published version) and those made from BYTES."""
    name = products.publishing_name(product)
    return sorted(
        set(LAYOUT.list_published_packages(name, store))
        | set(LAYOUT.list_packages(name, store))
    )


def check_not_published_with(product: str, version: str, dataset: str) -> None:
    """Raises when `version` was published with `dataset`'s package from its build, so no
    package is made for it after publish."""
    published = published_packages(product, version)
    if dataset in published:
        raise ValueError(
            f"{product} {version} was published with {dataset}'s package from its build "
            f"({published[dataset]}): that's its package"
        )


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
    itself (see `differences`). Refused when the version was published with the dataset's
    package (`published/package/{dataset}`): that one is the package.
    """
    check_not_published_with(product, version, dataset)
    key = LAYOUT.package_path(products.publishing_name(product), version, dataset)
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
            "or publish a build that packages it."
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

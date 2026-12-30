"""Keys and models for lifecycle's stores: product builds and their plans in the builds
bucket, drafts and published versions in the publishing bucket, and dataset archives in the
recipes bucket."""

from __future__ import annotations

import re
from abc import ABC
from dataclasses import dataclass
from datetime import datetime
from typing import Literal, Protocol

from pydantic import BaseModel

from dcpy import configuration
from dcpy.connectors.ingest_datastore import DatasetType

#### Publishing/Artifact Keys ####
# The builds bucket (BUILDS_BUCKET; Azure's `builds`):
#   {product}/{build id}/{plan|build|package|qa}/          disposable
# The publishing bucket (PUBLISHING_BUCKET; Azure's `products`):
#   {product}/{version}/draft/{revision}/{stage}/          kept: a copy of the whole build
#   {product}/{version}/published/{stage}/                 kept
#   {product}/{version}/published/package/{dataset}/       kept: a dataset's package, built
#                                                          in-build and published with it
#   {product}/{version}/packages/{dataset}/                kept: a dataset's package made
#                                                          from BYTES (the stopgap)
#   {product}/{version}/distribution/receipts/{dataset}.{destination}/{timestamp}.json
#                                                          kept: a distribution receipt, a push
# With BUILDS_BUCKET unset, builds share the publishing bucket under `builds/` (DigitalOcean's
# edm-publishing). Every path is built by `PublishingLayout` below; `bucket_for` says which bucket
# a key is in.

BuildStage = Literal["plan", "build", "package", "qa"]
BUILD_STAGES: tuple[BuildStage, ...] = ("plan", "build", "package", "qa")

# A build id is `{timestamp}-{version}`, e.g. `20261205T1432-26v1`: timestamp first, so a
# product's builds sort by start time.
BUILD_TIMESTAMP_FORMAT = "%Y%m%dT%H%M"
_BUILD_ID = re.compile(r"^(?P<timestamp>\d{8}T\d{4})-(?P<version>.+)$")


# Distribution receipts, a version's record of its pushes to destinations.
RECEIPTS_FOLDER = "distribution/receipts"
# A receipt's file name: when its push finished, in UTC.
RECEIPT_TIMESTAMP_FORMAT = "%Y%m%dT%H%M%SZ"


def make_build_id(version: str, timestamp: str | datetime | None = None) -> str:
    """`{timestamp}-{version}`; the timestamp defaults to now."""
    match timestamp:
        case None:
            timestamp = datetime.now().strftime(BUILD_TIMESTAMP_FORMAT)
        case datetime():
            timestamp = timestamp.strftime(BUILD_TIMESTAMP_FORMAT)
    build_id = f"{timestamp}-{version}"
    parse_build_id(build_id)
    return build_id


def parse_build_id(build_id: str) -> tuple[str, str]:
    """`20261205T1432-26v1` -> (`20261205T1432`, `26v1`)."""
    match = _BUILD_ID.match(build_id)
    if not match:
        raise ValueError(
            f"Build id '{build_id}' should be '{{timestamp}}-{{version}}', "
            "e.g. '20261205T1432-26v1'"
        )
    return match["timestamp"], match["version"]


class ProductKey(ABC):
    product: str

    @property
    def path(self) -> str:
        return LAYOUT.path(self)


@dataclass
class PublishKey(ProductKey):
    product: str
    version: str

    def __str__(self):
        return f"{self.product} - {self.version}"


@dataclass
class DraftKey(ProductKey):
    product: str
    version: str
    revision: str

    def __str__(self):
        return f"Draft: {self.product} - {self.version} ({self.revision})"


@dataclass
class BuildKey(ProductKey):
    """A stage of a build, or the whole build with `stage=None`. `build` is the build's
    timestamp, with `version`, or its whole id `{timestamp}-{version}`."""

    product: str
    build: str
    version: str | None = None
    stage: BuildStage | None = "build"

    def __str__(self):
        return f"Build: {self.product} - {self.build_id}"

    @property
    def build_id(self) -> str:
        return f"{self.build}-{self.version}" if self.version else self.build

    @classmethod
    def from_build_id(
        cls, product: str, build_id: str, stage: BuildStage | None = "build"
    ) -> BuildKey:
        timestamp, version = parse_build_id(build_id)
        return cls(product, build=timestamp, version=version, stage=stage)


@dataclass
class PlanKey(ProductKey):
    """A build's plan: `version` is the build id."""

    product: str
    version: str
    revision: str = ""

    def __str__(self):
        return f"Plan: {self.product} - {self.version}"


@dataclass
class PrivateKey(ProductKey):
    """Key for private datasets stored in edm-private bucket.

    Simple structure: {dataset}/{version}
    No folder_name hierarchy like publish/draft/build.
    """

    product: str
    version: str

    def __str__(self):
        return f"Private: {self.product} - {self.version}"


def builds_bucket() -> str | None:
    """The bucket builds and their plans are in: BUILDS_BUCKET, or PUBLISHING_BUCKET when unset."""
    return configuration.BUILDS_BUCKET or configuration.PUBLISHING_BUCKET


def builds_have_own_bucket() -> bool:
    """Whether BUILDS_BUCKET names a bucket other than PUBLISHING_BUCKET."""
    own = configuration.BUILDS_BUCKET
    return bool(own) and own != configuration.PUBLISHING_BUCKET


def bucket_for(key: ProductKey) -> str:
    """The bucket `key` is in: a build or plan in the builds bucket, a draft or published
    version in the publishing bucket."""
    match key:
        case BuildKey() | PlanKey():
            bucket = builds_bucket()
        case DraftKey() | PublishKey():
            bucket = configuration.PUBLISHING_BUCKET
        case _:
            raise TypeError(f"No bucket for {type(key).__name__}")
    assert bucket, "'PUBLISHING_BUCKET' must be defined to use the publishing stores"
    return bucket


class Lister(Protocol):
    """What listing versions needs from storage."""

    def exists(self, key: str) -> bool: ...

    def get_subfolders(self, prefix: str) -> list[str]: ...


def _subfolders(storage: Lister, prefix: str) -> list[str]:
    return storage.get_subfolders(prefix) if storage.exists(prefix) else []


class PublishingLayout:
    # The stage of a draft or published version that readers read by default.
    CONTENT_STAGE: BuildStage = "build"
    # The stage holding a build's packages, a folder per dataset(-variant).
    PACKAGE_STAGE: BuildStage = "package"

    @property
    def builds_folder(self) -> str:
        """Where builds sit in their bucket: `builds` when they share the publishing bucket,
        the root (empty) in a bucket of their own."""
        return "" if builds_have_own_bucket() else "builds"

    def builds_root(self, product: str) -> str:
        return f"{self.builds_folder}/{product}" if self.builds_folder else product

    def build_root(self, product: str, build_id: str) -> str:
        return f"{self.builds_root(product)}/{build_id}"

    def version_root(self, product: str, version: str) -> str:
        return f"{product}/{version}"

    def drafts_root(self, product: str, version: str) -> str:
        return f"{self.version_root(product, version)}/draft"

    def package_path(self, product: str, version: str, dataset: str) -> str:
        """A dataset's package made from BYTES after publish (the stopgap)."""
        return f"{self.version_root(product, version)}/packages/{dataset}"

    def published_packages_root(self, product: str, version: str) -> str:
        """A published version's packages: its build's package stage, copied with it."""
        return self.files_path(PublishKey(product, version), self.PACKAGE_STAGE)

    def published_package_path(self, product: str, version: str, dataset: str) -> str:
        return f"{self.published_packages_root(product, version)}/{dataset}"

    def receipts_root(self, product: str, version: str) -> str:
        return f"{self.version_root(product, version)}/{RECEIPTS_FOLDER}"

    def receipts_path(
        self, product: str, version: str, dataset: str, destination: str
    ) -> str:
        """The folder of a dataset's distribution receipts for one destination, a file per
        push."""
        return f"{self.receipts_root(product, version)}/{dataset}.{destination}"

    def receipt_path(
        self,
        product: str,
        version: str,
        dataset: str,
        destination: str,
        timestamp: datetime,
    ) -> str:
        folder = self.receipts_path(product, version, dataset, destination)
        return f"{folder}/{timestamp.strftime(RECEIPT_TIMESTAMP_FORMAT)}.json"

    def path(self, key: ProductKey) -> str:
        match key:
            case PublishKey():
                return f"{self.version_root(key.product, key.version)}/published"
            case DraftKey():
                return f"{self.drafts_root(key.product, key.version)}/{key.revision}"
            case BuildKey():
                parse_build_id(key.build_id)
                root = self.build_root(key.product, key.build_id)
                return f"{root}/{key.stage}" if key.stage else root
            case PlanKey():
                parse_build_id(key.version)
                path = f"{self.build_root(key.product, key.version)}/plan"
                return f"{path}/{key.revision}" if key.revision else path
            case PrivateKey():
                return f"{key.product}/{key.version}"
        raise TypeError(f"No path for {type(key).__name__}")

    def files_path(self, key: ProductKey, stage: BuildStage | None = None) -> str:
        """Where a key's files are. A draft or published version holds its build's stage
        folders; its files are those of `stage`, by default the build's output (`build/`)."""
        if isinstance(key, DraftKey | PublishKey):
            return f"{self.path(key)}/{stage or self.CONTENT_STAGE}"
        return self.path(key)

    def _versions_with(self, product: str, folder: str, storage: Lister) -> list[str]:
        return [
            version
            for version in _subfolders(storage, product)
            if storage.exists(f"{self.version_root(product, version)}/{folder}")
        ]

    def list_published(self, product: str, storage: Lister) -> list[str]:
        return self._versions_with(product, "published", storage)

    def list_draft_revisions(
        self, product: str, version: str, storage: Lister
    ) -> list[str]:
        return _subfolders(storage, self.drafts_root(product, version))

    def list_drafts(self, product: str, storage: Lister) -> list[tuple[str, str]]:
        """(version, revision) of every draft."""
        return [
            (version, revision)
            for version in self._versions_with(product, "draft", storage)
            for revision in storage.get_subfolders(self.drafts_root(product, version))
        ]

    def list_packages(self, product: str, storage: Lister) -> list[tuple[str, str]]:
        """(version, dataset) of every package made from BYTES."""
        return [
            (version, dataset)
            for version in self._versions_with(product, "packages", storage)
            for dataset in storage.get_subfolders(
                f"{self.version_root(product, version)}/packages"
            )
        ]

    def list_published_packages(
        self, product: str, storage: Lister
    ) -> list[tuple[str, str]]:
        """(version, dataset) of every package published with its version: one listing per
        published version."""
        return [
            (version, dataset)
            for version in self.list_published(product, storage)
            if version != "latest"
            for dataset in storage.get_subfolders(
                self.published_packages_root(product, version)
            )
        ]

    def list_receipts(
        self, product: str, storage: Lister
    ) -> list[tuple[str, str, str]]:
        """(version, dataset, destination) of every version pushed to a destination, from its
        distribution receipts, once however many times it was pushed."""
        receipts = []
        for version in self._versions_with(product, RECEIPTS_FOLDER, storage):
            for folder in storage.get_subfolders(self.receipts_root(product, version)):
                dataset, _, destination = folder.partition(".")
                if destination:
                    receipts.append((version, dataset, destination))
        return receipts

    def list_builds(self, product: str, storage: Lister) -> list[str]:
        return _subfolders(storage, self.builds_root(product))

    def list_plans(self, product: str, storage: Lister) -> list[str]:
        return [
            build_id
            for build_id in self.list_builds(product, storage)
            if storage.exists(f"{self.build_root(product, build_id)}/plan")
        ]


LAYOUT = PublishingLayout()


# DigitalOcean publishing prefixes -> product names (dcpy.lifecycle.products). Prefixes not
# listed keep their name: lift, and anything outside the layout.
DIGITALOCEAN_PRODUCT_PREFIXES = {
    "db-cbbr": "cbbr",
    "db-cdbg": "cdbg",
    "db-ceqr": "ceqr",
    "db-colp": "colp",
    "db-cpdb": "cpdb",
    "db-cscl": "cscl",
    "db-developments": "developments",
    "db-eddt": "edde",
    "db-facilities": "facilities",
    "db-factfinder": "factfinder",
    "db-factfinder-qa": "factfinder",
    "db-green-fast-track": "green_fast_track",
    "db-kpdb": "knownprojects",
    "db-pluto": "pluto",
    "db-template": "template",
    "db-zoningtaxlots": "zoningtaxlots",
}


def migrate_digitalocean_key(key: str) -> str | None:
    """Maps a key in DigitalOcean's publishing bucket to its key here, for the copy. Builds
    and plans aren't copied, nor are `latest/` folders: None. The only place DigitalOcean's
    layout appears.

    A DigitalOcean version is one build's output, so it lands in the `build/` folder, under
    the product's name (DIGITALOCEAN_PRODUCT_PREFIXES):
    `db-pluto/publish/25v1/x` -> `pluto/25v1/published/build/x`
    `db-pluto/draft/25v1/2-fix/x` -> `pluto/25v1/draft/2-fix/build/x`
    """
    match key.split("/"):
        case [_, "publish" | "draft", "latest", *_]:
            return None
        case [prefix, "publish", version, *rest] if prefix and version:
            product = DIGITALOCEAN_PRODUCT_PREFIXES.get(prefix, prefix)
            return "/".join([LAYOUT.files_path(PublishKey(product, version)), *rest])
        case [prefix, "draft", version, revision, *rest] if (
            prefix and version and revision
        ):
            product = DIGITALOCEAN_PRODUCT_PREFIXES.get(prefix, prefix)
            return "/".join(
                [LAYOUT.files_path(DraftKey(product, version, revision)), *rest]
            )
        case [_, "build" | "plan", *_]:
            return None
    raise ValueError(f"Not a DigitalOcean publishing key: '{key}'")


#### Recipe/Dataset Models ####


class RawDatasetKey(BaseModel, extra="forbid"):
    id: str
    timestamp: datetime
    filename: str


class DatasetKey(BaseModel, extra="forbid"):
    id: str
    version: str


def _type_to_extension(dst: DatasetType) -> str:
    mapping = {"pg_dump": "sql", "csv": "csv", "parquet": "parquet", "xlsx": "xlsx"}
    return mapping[dst]


class Dataset(BaseModel, extra="forbid"):
    id: str
    version: str
    file_type: DatasetType | None = None

    @property
    def file_name(self) -> str:
        if self.file_type is None:
            raise Exception("File type must be defined to get file name")
        return f"{self.id}.{_type_to_extension(self.file_type)}"

    @property
    def key(self) -> DatasetKey:
        return DatasetKey(id=self.id, version=self.version)

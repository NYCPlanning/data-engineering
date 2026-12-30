"""Unified EDM connectors for publishing workflows.

This module provides connectors for different stages of the EDM publishing pipeline:
- DraftsConnector: For draft versions with version.revision structure
- BuildsConnector: For build artifacts
- PublishedConnector: For published versions
- PlanConnector: For planned recipes
"""

import os
import shutil
import uuid
from dataclasses import asdict, dataclass, replace
from pathlib import Path
from typing import Callable, Unpack

from dcpy.configuration import (
    BUILD_NAME,
    PUBLISHING_BUCKET,
    PUBLISHING_BUCKET_ROOT_FOLDER,
)
from dcpy.connectors import checks
from dcpy.connectors.hybrid_pathed_storage import (
    PathedStorageConnector,
    S3Kwargs,
    StorageType,
)
from dcpy.connectors.registry import VersionedConnector
from dcpy.lifecycle import products
from dcpy.lifecycle.stores.models import (
    LAYOUT,
    BuildKey,
    DraftKey,
    PlanKey,
    PrivateKey,
    ProductKey,
    PublishKey,
    builds_bucket,
    builds_have_own_bucket,
    parse_build_id,
)
from dcpy.utils import s3, s3_metadata
from dcpy.utils.logging import logger

_TEMP_PUBLISHING_FILE_SUFFIXES = {
    ".zip",
    ".parquet",
    ".csv",
    ".pdf",
    ".xlsx",
    ".json",
    ".text",
}

# All Postgres build/transform databases in the edm-data cluster (one per product).
# Source of truth for admin tooling that operates across the whole cluster, e.g.
# stale-schema cleanup and disk-usage reporting.
BUILD_DBS = [
    "db-cbbr",
    "db-cdbg",
    "db-ceqr",
    "db-checkbook",
    "db-colp",
    "db-cpdb",
    "db-cscl",
    "db-devdb",
    "db-facilities",
    "db-green-fast-track",
    "db-pluto",
    "db-template",
    "db-ztl",
    "kpdb",
]


def _map_product_name(product: str) -> str:
    """A product's prefix in the publishing store."""
    return products.publishing_name(product)


def _bucket() -> str:
    assert PUBLISHING_BUCKET, (
        "'PUBLISHING_BUCKET' must be defined to use edm connectors"
    )
    return PUBLISHING_BUCKET


def _builds_bucket() -> str:
    bucket = builds_bucket()
    assert bucket, "'PUBLISHING_BUCKET' must be defined to use edm connectors"
    return bucket


@dataclass
class EdmConnectorConfig:
    """Configuration for EDM connector behavior."""

    conn_type: str
    folder_name: str  # e.g., "draft", "build", "publish", "plan"
    key_factory: Callable[
        [str, str, dict], ProductKey
    ]  # (product, version, kwargs) -> ProductKey
    version_parser: Callable[[str], dict] | None = (
        None  # version string -> dict of parsed parts
    )
    list_versions_impl: Callable[["EdmConnector", str, dict], list[str]] | None = None
    supports_latest: bool = True
    metadata_generator: Callable[[], dict] | None = None
    # Reuse a complete local copy of a whole-version directory pull. Only safe where a
    # version's contents never change once pushed.
    cache_directory_pulls: bool = False
    # In the builds store (builds and their plans, models.builds_bucket): the one store whose
    # keys may be rewritten or deleted. Everything else is immutable (see
    # PathedStorageConnector.push).
    builds_store: bool = False


class EdmConnector(VersionedConnector, arbitrary_types_allowed=True):
    """Unified connector for all EDM publishing workflows."""

    conn_type: str
    _storage: PathedStorageConnector | None = None
    _config: EdmConnectorConfig
    _s3: S3Kwargs

    def __init__(
        self,
        config: EdmConnectorConfig,
        storage: PathedStorageConnector | None = None,
        s3: S3Kwargs | None = None,
        **kwargs,
    ):
        # Pass conn_type to Pydantic initialization
        super().__init__(conn_type=config.conn_type, **kwargs)
        self._config = config
        # Bucket, endpoint and keys for the default S3 storage; whatever is left out comes
        # from PUBLISHING_BUCKET (BUILDS_BUCKET for the builds store) and the AWS_* environment.
        self._s3 = s3 or {}
        if storage is not None:
            self._storage = storage

    @property
    def storage(self) -> PathedStorageConnector:
        if self._storage is None:
            bucket, root_folder = _bucket(), PUBLISHING_BUCKET_ROOT_FOLDER
            if self._config.builds_store and builds_have_own_bucket():
                bucket, root_folder = _builds_bucket(), ""
            s3: S3Kwargs = {"s3_bucket": bucket, **self._s3}
            self._storage = PathedStorageConnector.from_storage_kwargs(
                conn_type=self.conn_type,
                storage_backend=StorageType.S3,
                root_folder=root_folder,
                _validate_root_path=False,
                **s3,
            )
        return self._storage

    def check(
        self, timeout: float = checks.DEFAULT_TIMEOUT_SECONDS
    ) -> checks.CheckResult:
        return self.storage.check(timeout)

    def _path(self, product_key: ProductKey) -> str:
        return LAYOUT.path(product_key)

    def _key(self, key: str, version: str, kwargs: dict | None = None) -> ProductKey:
        """The key for a product and version string. A builds or plan connector's version
        is the build id `{timestamp}-{version}`; a builds connector's `stage` kwarg picks a
        stage (default `build`, None for the whole build)."""
        if self._config.folder_name == "build":
            build_key = BuildKey.from_build_id(_map_product_name(key), version)
            return replace(build_key, stage=(kwargs or {}).get("stage", "build"))
        version_parts = (
            self._config.version_parser(version) if self._config.version_parser else {}
        )
        return self._config.key_factory(key, version, version_parts)

    @property
    def default_read_stage(self) -> str | None:
        """The stage a recipe input reads when it names none: a draft's or published
        version holds its build's stage folders, and inputs want the build's output."""
        if self._config.folder_name in ("draft", "publish"):
            return LAYOUT.CONTENT_STAGE
        return None

    def version_path(self, key: str, version: str, **kwargs) -> str:
        """Where a product version sits in this store."""
        return self._path(self._key(key, version, kwargs))

    def _read_root(self, product_key: ProductKey, path: str, kwargs: dict) -> str:
        """What a read of `path` in a version is relative to: a draft's or published
        version's files (a `stage` kwarg picks the stage), or the whole version for a
        directory read without a `stage`."""
        if not path and "stage" not in kwargs:
            return self._path(product_key)
        return LAYOUT.files_path(product_key, kwargs.get("stage"))

    def _parse_version(self, version: str) -> tuple[str, str]:
        """Parse version string using the configured version_parser.

        Returns a tuple (version, revision) for backwards compatibility with tests.
        """
        if self._config.version_parser:
            parsed = self._config.version_parser(version)
            # Return tuple for backwards compatibility
            return parsed.get("version", ""), parsed.get("revision", "")
        return ("", "")

    def _download_file(
        self,
        product_key: ProductKey,
        filepath: str,
        output_dir: Path | None = None,
        root: str | None = None,
    ) -> Path:
        output_dir = output_dir or Path(".")
        root = root or self._path(product_key)

        # Determine if we're downloading a directory or a file
        # If filepath is empty, we're downloading the entire version directory
        is_directory_download = not filepath or filepath.endswith("/")

        if is_directory_download:
            # For directory downloads, use the product_key.path as the source
            # and output_dir as the destination
            source_key = root
            output_filepath = output_dir
        else:
            # For file downloads, build the full source path
            source_key = f"{root}/{filepath}"
            is_file_path = output_dir.suffix in _TEMP_PUBLISHING_FILE_SUFFIXES
            output_filepath = (
                output_dir / Path(filepath).name if not is_file_path else output_dir
            )

        # A marker beside the directory is written only after the whole download
        # succeeds, so an interrupted pull is downloaded again rather than reused.
        use_cache = (
            is_directory_download
            and self._config.cache_directory_pulls
            and getattr(product_key, "version", None) != "latest"
        )
        abs_output = output_filepath.absolute()
        complete_marker = abs_output.with_name(f"{abs_output.name}.pull_complete")
        if use_cache and output_filepath.is_dir() and complete_marker.exists():
            logger.info(f"Using cached {output_filepath}")
            return output_filepath

        logger.info(
            f"Downloading {product_key}, {filepath or '(entire directory)'} -> {output_filepath}"
        )

        if not self.storage.exists(source_key):
            # Provide helpful error with available files/versions
            error_msg = f"{'Directory' if is_directory_download else 'File'} {source_key} not found"

            # Check if the product version directory exists
            version_path = self._path(product_key)
            if self.storage.exists(version_path):
                # List available files in this version
                try:
                    available_files = self.storage.get_subfolders(version_path)
                    if available_files:
                        error_msg += (
                            f"\n\nAvailable files/directories in {version_path}:"
                        )
                        for file in available_files[:10]:  # Limit to first 10
                            error_msg += f"\n  - {file}"
                        if len(available_files) > 10:
                            error_msg += f"\n  ... and {len(available_files) - 10} more"
                except Exception:
                    pass  # If listing fails, just show the basic error
            else:
                # Version directory doesn't exist, list available versions
                try:
                    available_versions = self.list_versions(product_key.product)
                    if available_versions:
                        error_msg += (
                            f"\n\nVersion {version_path.split('/')[-1]} not found."
                        )
                        error_msg += (
                            f"\n\nAvailable versions for {product_key.product}:"
                        )
                        for version in available_versions[:10]:  # Limit to first 10
                            error_msg += f"\n  - {version}"
                        if len(available_versions) > 10:
                            error_msg += (
                                f"\n  ... and {len(available_versions) - 10} more"
                            )
                except Exception:
                    pass  # If listing fails, just show the basic error

            raise FileNotFoundError(error_msg)

        self.storage.pull(key=source_key, destination_path=output_filepath)
        if use_cache:
            complete_marker.touch()
        return output_filepath

    def pull_versioned(
        self, key: str, version: str, destination_path: Path, **kwargs
    ) -> dict:
        product_key = self._key(key, version, kwargs)

        # Handle filepath/dataset parameters
        filepath = kwargs.get("filepath", kwargs.get("source_path", ""))
        dataset = kwargs.get("dataset")
        path_prefix = f"{dataset}/" if dataset else ""
        full_filepath = f"{path_prefix}{filepath}"

        pulled_path = self._download_file(
            product_key,
            full_filepath,
            destination_path,
            root=self._read_root(product_key, full_filepath, kwargs),
        )
        return {"path": pulled_path}

    def push_versioned(self, key: str, version: str, **kwargs) -> dict:
        source_path = kwargs.get("source_path")
        if not source_path:
            raise ValueError("source_path is required for push_versioned")

        product_key = self._key(key, version, kwargs)

        # Build target key
        target_path = kwargs.get("target_path", "")
        version_path = self._path(product_key)
        full_target_key = (
            f"{version_path}/{target_path}" if target_path else version_path
        )

        logger.info(
            f"Pushing to {self._config.folder_name}: {source_path} -> {full_target_key}"
        )

        # Add metadata if available
        # `overwrite` isn't the caller's to pass: only the builds store's keys may change.
        push_kwargs = {
            k: v
            for k, v in kwargs.items()
            if k not in ["source_path", "target_path", "stage", "overwrite"]
        }
        if self._config.metadata_generator and "metadata" not in push_kwargs:
            push_kwargs["metadata"] = self._config.metadata_generator()

        result = self.storage.push(
            key=full_target_key,
            filepath=source_path,
            overwrite=self._config.builds_store,
            **push_kwargs,
        )
        return result

    def list_versions(self, key: str, *, sort_desc: bool = True, **kwargs) -> list[str]:
        mapped_key = _map_product_name(key)
        if self._config.list_versions_impl:
            versions = self._config.list_versions_impl(self, mapped_key, kwargs)
        else:
            # Default implementation
            folder_key = f"{mapped_key}/{self._config.folder_name}"
            if not self.storage.exists(folder_key):
                return []
            versions = self.storage.get_subfolders(folder_key)

        return sorted(versions, reverse=sort_desc)

    def get_latest_version(self, key: str, **kwargs) -> str:
        if not self._config.supports_latest:
            raise NotImplementedError(
                "Builds don't have a meaningful 'latest' version. Use list_versions() to see available builds."
            )
        versions = self.list_versions(key)
        if not versions:
            raise IndexError(f"No versions found for '{key}'")
        return versions[0]

    def version_exists(self, key: str, version: str, **kwargs) -> bool:
        return version in self.list_versions(key)

    def resource_exists(
        self, key: str, version: str, resource_path: str, **kwargs
    ) -> bool:
        """Check if a resource exists in the product version.

        Args:
            key: Product name
            version: Version string
            resource_path: Path to resource within version (e.g., "build_metadata.json")
            **kwargs: Additional arguments

        Returns:
            True if resource exists, False otherwise
        """
        product_key = self._key(key, version, kwargs)

        # Build full storage key
        root = self._read_root(product_key, resource_path, kwargs)
        full_key = f"{root}/{resource_path}" if resource_path else root

        return self.storage.exists(full_key)

    def data_local_sub_path(self, key: str, *, version: str, **kwargs) -> Path:
        # This could also be configurable if needed
        return Path("edm") / self._config.folder_name / "datasets" / key / version


# Version parsers
def _parse_draft_version(version: str) -> dict:
    """Parse version in format 'version.revision' into dict."""
    if "." not in version:
        raise ValueError(f"Version '{version}' should be in format 'version.revision'")
    parts = version.rsplit(".", 1)
    return {"version": parts[0], "revision": parts[1]}


# Key factories
def _create_draft_key(product: str, version: str, parsed: dict) -> DraftKey:
    mapped_product = _map_product_name(product)
    return DraftKey(
        mapped_product, version=parsed["version"], revision=parsed["revision"]
    )


def _create_build_key(product: str, version: str, parsed: dict) -> BuildKey:
    mapped_product = _map_product_name(product)
    return BuildKey(mapped_product, build=version)


def _create_publish_key(product: str, version: str, parsed: dict) -> PublishKey:
    mapped_product = _map_product_name(product)
    return PublishKey(mapped_product, version=version)


def _create_plan_key(product: str, version: str, parsed: dict) -> PlanKey:
    """Create plan key. A plan's version is its build's id; plans have no revisions."""
    mapped_product = _map_product_name(product)
    return PlanKey(mapped_product, version=version, revision="")


def _create_private_key(product: str, version: str, parsed: dict) -> PrivateKey:
    """Create private key. Private datasets are stored at {dataset}/{version}/."""
    return PrivateKey(product=product, version=version)


# List versions implementations
# Note: key is already mapped by the time it reaches these functions.
def _list_draft_versions(
    connector: "EdmConnector", key: str, kwargs: dict
) -> list[str]:
    """List draft versions in version.revision format."""
    return [
        f"{version}.{revision}"
        for version, revision in LAYOUT.list_drafts(key, connector.storage)
    ]


def _list_plan_versions(connector: "EdmConnector", key: str, kwargs: dict) -> list[str]:
    """List plan versions. Plans don't use revisions: the version is the identifier."""
    return LAYOUT.list_plans(key, connector.storage)


def _list_build_versions(
    connector: "EdmConnector", key: str, kwargs: dict
) -> list[str]:
    return LAYOUT.list_builds(key, connector.storage)


def _list_published_versions(
    connector: "EdmConnector", key: str, kwargs: dict
) -> list[str]:
    # DigitalOcean's `publish/latest/` copy isn't a version.
    return [v for v in LAYOUT.list_published(key, connector.storage) if v != "latest"]


# Metadata generators
def _generate_build_metadata() -> dict:
    """Generate standard S3 metadata for builds."""
    return s3_metadata.standard()


# Factory functions
def create_drafts_connector(
    storage: PathedStorageConnector | None = None,
    conn_type: str | None = None,
    **s3: Unpack[S3Kwargs],
) -> EdmConnector:
    config = EdmConnectorConfig(
        conn_type=conn_type or "edm.publishing.drafts",
        folder_name="draft",
        key_factory=_create_draft_key,
        version_parser=_parse_draft_version,
        list_versions_impl=_list_draft_versions,
    )
    return EdmConnector(config=config, storage=storage, s3=s3)


def create_builds_connector(
    storage: PathedStorageConnector | None = None,
    conn_type: str | None = None,
    **s3: Unpack[S3Kwargs],
) -> "_BuildsConnector":
    config = EdmConnectorConfig(
        conn_type=conn_type or "edm.publishing.builds",
        folder_name="build",
        key_factory=_create_build_key,
        list_versions_impl=_list_build_versions,
        supports_latest=False,
        metadata_generator=_generate_build_metadata,
        builds_store=True,
    )
    # Create instance using object.__new__ to bypass custom __new__ logic
    connector = object.__new__(_BuildsConnector)
    EdmConnector.__init__(connector, config=config, storage=storage, s3=s3)
    return connector


def create_published_connector(
    storage: PathedStorageConnector | None = None,
    conn_type: str | None = None,
    **s3: Unpack[S3Kwargs],
) -> EdmConnector:
    config = EdmConnectorConfig(
        conn_type=conn_type or "edm.publishing.published",
        folder_name="publish",
        key_factory=_create_publish_key,
        list_versions_impl=_list_published_versions,
    )
    return EdmConnector(config=config, storage=storage, s3=s3)


def create_plan_connector(
    storage: PathedStorageConnector | None = None,
    conn_type: str | None = None,
    **s3: Unpack[S3Kwargs],
) -> "_PlanConnector":
    config = EdmConnectorConfig(
        conn_type=conn_type or "edm.publishing.plan",
        folder_name="plan",
        key_factory=_create_plan_key,
        list_versions_impl=_list_plan_versions,
        supports_latest=True,
        metadata_generator=_generate_build_metadata,
        builds_store=True,
    )
    # Create instance using object.__new__ to bypass custom __new__ logic
    connector = object.__new__(_PlanConnector)
    EdmConnector.__init__(connector, config=config, storage=storage, s3=s3)
    return connector


def create_private_connector(
    storage: PathedStorageConnector | None = None,
    conn_type: str | None = None,
    **s3: Unpack[S3Kwargs],
) -> EdmConnector:
    """Create a connector for private datasets in edm-private bucket.

    Private datasets are stored at {dataset}/{version}/ without folder hierarchy.
    No config.json required - just the data files.
    """
    config = EdmConnectorConfig(
        conn_type=conn_type or "edm.private",
        folder_name="",  # No folder hierarchy for private datasets
        key_factory=_create_private_key,
        supports_latest=True,
        cache_directory_pulls=True,
    )
    return EdmConnector(config=config, storage=storage, s3=s3)


# Connector wrapper classes for backwards compatibility
class DraftsConnector:
    """Connector for EDM draft publishing workflows.

    This is a compatibility wrapper around the unified EdmConnector.
    """

    def __new__(  # type: ignore[misc]
        cls, storage: PathedStorageConnector | None = None, **kwargs
    ) -> EdmConnector:
        """Create a DraftsConnector instance."""
        return create_drafts_connector(storage=storage)

    @staticmethod
    def create(
        storage: PathedStorageConnector | None = None,
        conn_type: str | None = None,
        **s3: Unpack[S3Kwargs],
    ) -> EdmConnector:
        """Create a DraftsConnector with lazy-loaded S3 storage."""
        return create_drafts_connector(storage=storage, conn_type=conn_type, **s3)


class _BuildsConnector(EdmConnector):
    """Internal BuildsConnector implementation.

    Extends the unified EdmConnector with build-specific push logic.
    """

    def _upload_build(
        self,
        build_dir: Path,
        product: str,
        *,
        build_name: str | None = None,
        merge: bool = False,
        stage: str | None = None,
    ) -> BuildKey:
        """
        Uploads a product build to an S3 bucket using cloudpathlib.

        This function handles uploading a local output folder to a specified
        location in an S3 bucket. The path, product, and build name must be
        provided.

        Raises:
            FileNotFoundError: If the provided output_path does not exist.
            ValueError: If the build name is not provided and cannot be found in the environment variables.
        """
        if not build_dir.exists():
            raise FileNotFoundError(f"Path {build_dir} does not exist")
        build_name = build_name or BUILD_NAME
        if not build_name:
            raise ValueError(
                f"Build name supplied via CLI or the env var 'BUILD_NAME' cannot be '{build_name}'."
            )
        # The product's publishing name (dcpy.lifecycle.products)
        build_key = self._key(product, build_name, {"stage": stage or "build"})
        assert isinstance(build_key, BuildKey)
        build_path = self._path(build_key)

        logger.info(f"Uploading {build_dir} to {build_path}")

        # Generate metadata using the config's metadata_generator
        metadata = (
            self._config.metadata_generator() if self._config.metadata_generator else {}
        )

        self.storage.push(
            key=build_path,
            filepath=str(build_dir),
            metadata=metadata,
            merge=merge,
            overwrite=self._config.builds_store,
        )

        return build_key

    def push_versioned(self, key: str, version: str, **kwargs) -> dict:
        # For builds, the "version" is the build name/ID
        connector_args = kwargs["connector_args"]
        logger.info(f"Pushing build for product: {key}, build: {version}")
        result = self._upload_build(
            build_dir=kwargs["build_path"],
            product=key,
            build_name=version,
            merge=bool(connector_args.get("merge", False)),
            stage=kwargs.get("stage"),
        )
        return asdict(result)

    ### A build's stage folders, cached on this machine
    # Every build stage ends by pushing its output folder here (push_stage), and the next
    # stage pulls it (pull_stage). On one runner that pull reads nothing from the store: a push
    # leaves its files in a local cache under their key, hard-linked (copied across
    # filesystems), and a pull of a key that isn't cached downloads it there. The cache is in
    # the lifecycle data dir (`store_cache/`), so it goes with a run's data dir. A cached folder
    # is complete (a marker is written last) and read-only: nothing writes into it, and a
    # pushed file mustn't be rewritten in place afterwards (write a new file instead).
    def cache_path(self, product: str, build_id: str, stage: str) -> Path:
        """Where the stage folder's cached copy is, whether or not it's there."""
        from dcpy.lifecycle import config as lifecycle_config

        key = self._key(product, build_id, {"stage": stage})
        return (
            Path(lifecycle_config.CONF["local_data_path"])
            / "store_cache"
            / self.conn_type
            / self._path(key)
        )

    def push_stage(
        self, product: str, build_id: str, stage: str, source: Path
    ) -> BuildKey:
        """Push the local folder `source` as the build's `stage` folder, replacing what's there,
        and cache it."""
        key = self._upload_build(source, product, build_name=build_id, stage=stage)
        cached = self.cache_path(product, build_id, stage)
        cache_folder(cached, lambda tmp: link_tree(source, tmp))
        return key

    def pull_stage(self, product: str, build_id: str, stage: str) -> Path:
        """The build's `stage` folder, local and read-only: the cached copy, downloaded into
        the cache first when this machine hasn't pushed or pulled it."""
        cached = self.cache_path(product, build_id, stage)
        if cache_marker(cached).exists():
            logger.info(f"Using cached {product} {build_id} {stage}/: {cached}")
            return cached
        key = self._key(product, build_id, {"stage": stage})
        path = self._path(key)
        if not self.storage.exists(path):
            raise FileNotFoundError(f"{product} build {build_id} has no {stage}/")

        def download(tmp: Path) -> None:
            self.storage.pull(key=path, destination_path=tmp)

        cache_folder(cached, download)
        return cached

    def delete_build(self, product: str, build_id: str) -> None:
        """Delete a whole build, every stage. Builds are deleted whole, never in part."""
        parse_build_id(build_id)  # a whole build id, never a prefix of several
        build_root = LAYOUT.build_root(_map_product_name(product), build_id)
        assert self._config.builds_store
        logger.info(f"Deleting build {build_root}")
        self.storage.delete(build_root, overwrite=True)

    def data_local_sub_path(self, key: str, *, version: str, **kwargs) -> Path:
        # Builds use "builds" (plural) in the path
        return Path("edm") / "builds" / "datasets" / key / version


def cache_marker(folder: Path) -> Path:
    return folder.with_name(f"{folder.name}.complete")


def cache_folder(folder: Path, fill: Callable[[Path], None]) -> None:
    """(Re)make the cached `folder`: `fill` a fresh folder beside it, then move it into place
    and mark it complete. An interrupted fill leaves no marker, so it's never read."""
    marker = cache_marker(folder)
    marker.unlink(missing_ok=True)
    folder.parent.mkdir(parents=True, exist_ok=True)
    tmp = folder.with_name(f".{folder.name}.{uuid.uuid4().hex[:8]}")
    try:
        fill(tmp)
        tmp.mkdir(parents=True, exist_ok=True)  # an empty stage folder
        shutil.rmtree(folder, ignore_errors=True)
        tmp.rename(folder)
    finally:
        shutil.rmtree(tmp, ignore_errors=True)
    marker.touch()


def link_tree(
    source: Path,
    target: Path,
    *,
    skip: frozenset[str] | set[str] = frozenset(),
    only: set[str] | None = None,
) -> None:
    """`source`'s files at the same paths under `target`: hard links, or copies where a link
    can't be made (another filesystem). `skip`, `only`: paths relative to `source`."""
    for path in Path(source).rglob("*"):
        relative = path.relative_to(source)
        if path.is_dir() or str(relative) in skip:
            continue
        if only is not None and str(relative) not in only:
            continue
        dest = target / relative
        dest.parent.mkdir(parents=True, exist_ok=True)
        try:
            os.link(path.resolve(), dest)
        except OSError:
            shutil.copy2(path, dest)


class _PlanConnector(EdmConnector):
    """Internal PlanConnector implementation.

    Extends the unified EdmConnector with plan-specific push logic including revision numbering.
    """

    def _upload_plan(
        self,
        plan_dir: Path,
        product: str,
        version: str,
        *,
        plan_note: str = "",
        target_filename: str | None = None,
    ) -> PlanKey:
        """
        Uploads a planned recipe to S3.

        Plans are stored directly in their version's folder, without revision subfolders.
        The version string itself serves as the unique identifier.

        Args:
            plan_dir: Directory containing recipe.lock.yml or path to recipe.lock.yml file
            product: Product name (e.g., 'edde')
            version: Version string in any format (e.g., '2026:ar_edde:20260623T1809')
            plan_note: Unused for plans (kept for API compatibility)
            target_filename: Optional target filename (used when uploading a single file)

        Returns:
            PlanKey with empty revision

        Raises:
            FileNotFoundError: If the provided plan_dir does not exist.
        """
        if not plan_dir.exists():
            raise FileNotFoundError(f"Path {plan_dir} does not exist")

        # Plans don't use revisions - the version is the complete identifier
        plan_key = self._key(product, version)
        assert isinstance(plan_key, PlanKey)
        plan_path = self._path(plan_key)

        # Determine upload path
        if target_filename:
            # Single file upload - append filename to path
            upload_key = f"{plan_path.rstrip('/')}/{target_filename}"
            logger.info(f"Uploading plan file to {upload_key}")
        else:
            # Directory upload
            upload_key = plan_path
            logger.info(f"Uploading plan directory to {upload_key}")

        # Generate metadata using the config's metadata_generator
        metadata = (
            self._config.metadata_generator() if self._config.metadata_generator else {}
        )

        self.storage.push(
            key=upload_key,
            filepath=str(plan_dir),
            metadata=metadata,
            overwrite=self._config.builds_store,
        )

        return plan_key

    def push_versioned(self, key: str, version: str, **kwargs) -> dict:
        """Push a plan with automatic revision numbering."""
        plan_note = kwargs.get("plan_note", "")
        target_path = kwargs.get("target_path")

        logger.info(
            f"Pushing plan for product: {key}, version: {version}, note: {plan_note}"
        )
        result = self._upload_plan(
            plan_dir=Path(kwargs["source_path"]),
            product=key,
            version=version,
            plan_note=plan_note,
            target_filename=target_path,
        )
        return asdict(result)

    def data_local_sub_path(self, key: str, *, version: str, **kwargs) -> Path:
        # Plans use "plan" (singular) in the path
        return Path("edm") / "plan" / "datasets" / key / version


class BuildsConnector:
    """Connector for EDM build publishing workflows.

    This is a compatibility wrapper around the unified EdmConnector.
    """

    def __new__(  # type: ignore[misc]
        cls, storage: PathedStorageConnector | None = None, **kwargs
    ) -> "_BuildsConnector":
        """Create a BuildsConnector instance."""
        return create_builds_connector(storage=storage)

    @staticmethod
    def create(
        storage: PathedStorageConnector | None = None,
        conn_type: str | None = None,
        **s3: Unpack[S3Kwargs],
    ) -> "_BuildsConnector":
        """Create a BuildsConnector with lazy-loaded S3 storage."""
        return create_builds_connector(storage=storage, conn_type=conn_type, **s3)


class PublishedConnector:
    """Connector for EDM published workflows.

    This is a compatibility wrapper around the unified EdmConnector.
    """

    def __new__(  # type: ignore[misc]
        cls, storage: PathedStorageConnector | None = None, **kwargs
    ) -> EdmConnector:
        """Create a PublishedConnector instance."""
        return create_published_connector(storage=storage)

    @staticmethod
    def create(
        storage: PathedStorageConnector | None = None,
        conn_type: str | None = None,
        **s3: Unpack[S3Kwargs],
    ) -> EdmConnector:
        """Create a PublishedConnector with lazy-loaded S3 storage."""
        return create_published_connector(storage=storage, conn_type=conn_type, **s3)


class PlanConnector:
    """Connector for EDM plan workflows.

    This is a compatibility wrapper around the unified EdmConnector.
    """

    def __new__(  # type: ignore[misc]
        cls, storage: PathedStorageConnector | None = None, **kwargs
    ) -> "_PlanConnector":
        """Create a PlanConnector instance."""
        return create_plan_connector(storage=storage)

    @staticmethod
    def create(
        storage: PathedStorageConnector | None = None,
        conn_type: str | None = None,
        **s3: Unpack[S3Kwargs],
    ) -> "_PlanConnector":
        """Create a PlanConnector with lazy-loaded S3 storage."""
        return create_plan_connector(storage=storage, conn_type=conn_type, **s3)


class PrivateConnector:
    """Connector for private datasets in edm-private bucket.

    This is a compatibility wrapper around the unified EdmConnector.
    Private datasets are stored at {dataset}/{version}/ without config.json.
    """

    def __new__(  # type: ignore[misc]
        cls, storage: PathedStorageConnector | None = None, **kwargs
    ) -> EdmConnector:
        """Create a PrivateConnector instance."""
        return create_private_connector(storage=storage)

    @staticmethod
    def create(
        storage: PathedStorageConnector | None = None,
        conn_type: str | None = None,
        **s3: Unpack[S3Kwargs],
    ) -> EdmConnector:
        """Create a PrivateConnector with lazy-loaded S3 storage."""
        return create_private_connector(storage=storage, conn_type=conn_type, **s3)


# Helper function for external use
def get_builds(product: str) -> list[str]:
    """Get all build ids for a product."""
    mapped_product = _map_product_name(product)
    return sorted(
        s3.get_subfolders(_builds_bucket(), f"{LAYOUT.builds_root(mapped_product)}/"),
        reverse=True,
    )

import logging as default_logging
import os
import shutil
from datetime import datetime, timezone
from enum import Enum
from pathlib import Path
from typing import Any, Callable, Iterator, Unpack

from cloudpathlib import CloudPath, S3Client
from cloudpathlib.azure import AzureBlobClient
from typing_extensions import NotRequired, TypedDict

from dcpy.connectors import checks
from dcpy.connectors.registry import Connector
from dcpy.utils import s3 as s3_utils
from dcpy.utils import s3_metadata
from dcpy.utils.logging import logger

default_logging.getLogger("azure").setLevel(
    "ERROR"
)  # The Azure info logging is... verbose


class LocalPathWrapper:
    """
    Wrapper for pathlib.Path that provides a .copy() and .copytree() method,
    mimicking cloudpathlib.CloudPath's API for local paths.
    Supports '/' operator for path joining.
    """

    def __init__(self, path: Path | str):
        self.path = Path(path)

    def copy(self, destination: "Path | HybridPath", **kwargs):
        """Copy self to destination folder of file, if self is a file."""
        if not self.path.exists():
            raise ValueError(f"Path {self.path} doesn't exist.")
        elif not self.path.is_file():
            raise ValueError(
                f"Path {self.path} should be a file. To copy a directory tree use the method copytree."
            )

        if isinstance(destination, LocalPathWrapper):
            shutil.copy(self.path, destination.path)
        elif isinstance(destination, Path):
            shutil.copy(self.path, destination)
        else:
            destination.upload_from(self.path, **kwargs)
        return destination

    def rmtree(self):
        shutil.rmtree(self.path)

    def copytree(self, target: "Path | HybridPath", merge: bool = False):
        """
        Recursively copy this directory to the target path.
        If target exists, it will be overwritten - unless merge is True, in which case
        this directory's contents are added into target's existing contents instead
        (overwriting same-named files, leaving other existing files in target alone).
        """
        if isinstance(target, Path):
            target = LocalPathWrapper(target)

        if target.exists() and not merge:
            target.rmtree()

        if isinstance(target, LocalPathWrapper):
            shutil.copytree(self.path, target.path, dirs_exist_ok=merge)
        elif isinstance(target, Path):
            shutil.copytree(self.path, target, dirs_exist_ok=merge)
        else:
            target.upload_from(self.path)

        return target

    def __str__(self):
        return str(self.path)

    def __getattr__(self, attr):
        # Delegate other attributes/methods to the underlying Path
        return getattr(self.path, attr)

    def __truediv__(self, key: str | Path) -> "LocalPathWrapper":
        # Support '/' operator for path joining
        return LocalPathWrapper(self.path / key)


HybridPath = CloudPath | LocalPathWrapper


class ObjectExistsError(FileExistsError):
    """A write or delete that would change an existing object in immutable storage."""


class StorageType(Enum):
    S3 = "s3"
    AZURE = "az"
    LOCAL = "local"


class S3Endpoint(TypedDict, total=False):
    """The S3 service an S3-backed connector talks to. Anything left out comes from the AWS_*
    environment."""

    s3_endpoint_url: str | None
    s3_access_key_id: str | None
    s3_secret_access_key: str | None
    # Reach s3_endpoint_url even if DCPY_S3_ENDPOINT_DENYLIST names it (see
    # dcpy.utils.s3.resolve_endpoint). Set per connector, in its config.
    s3_denylist_exempt: bool


class S3Kwargs(S3Endpoint, total=False):
    """Where an S3-backed connector points: its endpoint, plus a bucket (default: the
    connector's own)."""

    s3_bucket: str


class StorageKwargs(TypedDict, total=True):
    storage_backend: StorageType
    s3_endpoint_url: NotRequired[str | None]
    s3_access_key_id: NotRequired[str | None]
    s3_secret_access_key: NotRequired[str | None]
    s3_denylist_exempt: NotRequired[bool]
    s3_bucket: NotRequired[str]
    local_dir: NotRequired[Path]
    az_connection_string: NotRequired[str]
    az_container_name: NotRequired[str]
    root_folder: NotRequired[str | Path]


class HybridPathedStorage:
    """Underlying storage for a connector.

    An S3 root path is built on first use, not when the storage is created: connectors are
    registered at import, and importing must work without S3 configured. The endpoint is
    resolved (and checked against the denylist) then.
    """

    storage_type: StorageType

    def __init__(
        self,
        storage_type: StorageType,
        root_path: HybridPath | None = None,
        *,
        make_root_path: Callable[[], HybridPath] | None = None,
        description: str = "",
    ):
        assert (root_path is None) != (make_root_path is None), (
            "pass exactly one of root_path, make_root_path"
        )
        self.storage_type = storage_type
        self._root_path = root_path
        self._make_root_path = make_root_path
        self._description = description

    @property
    def root_path(self) -> HybridPath:
        if self._root_path is None:
            assert self._make_root_path
            self._root_path = self._make_root_path()
        return self._root_path

    class Factory:
        @staticmethod
        def azure(
            az_container_name: str,
            az_connection_string: str | None = None,
            root_folder: Path | str = "",
        ) -> "HybridPathedStorage":
            root_path = AzureBlobClient(
                connection_string=az_connection_string
                or os.getenv("AZURE_STORAGE_CONNECTION_STRING")
            ).CloudPath(f"az://{az_container_name}/{root_folder}")
            return HybridPathedStorage(
                root_path=root_path, storage_type=StorageType.AZURE
            )

        @staticmethod
        def s3(
            s3_bucket: str,
            s3_endpoint_url: str | None = None,
            root_folder: Path | str = "",
            s3_file_metadata: dict | None = None,
            s3_access_key_id: str | None = None,
            s3_secret_access_key: str | None = None,
            s3_denylist_exempt: bool = False,
        ) -> "HybridPathedStorage":
            extra_args: dict[str, Any] = {}
            if s3_file_metadata:
                extra_args["Metadata"] = s3_metadata.for_write(s3_file_metadata)

            def make_root_path() -> HybridPath:
                # Left-out endpoint and keys come from the AWS_* environment.
                key_id, secret = s3_utils.resolve_credentials(
                    s3_access_key_id, s3_secret_access_key
                )
                return S3Client(
                    endpoint_url=s3_utils.resolve_endpoint(
                        s3_endpoint_url, denylist_exempt=s3_denylist_exempt
                    ),
                    aws_access_key_id=key_id,
                    aws_secret_access_key=secret,
                    extra_args=extra_args,
                ).CloudPath(f"s3://{s3_bucket}/{root_folder}")

            return HybridPathedStorage(
                storage_type=StorageType.S3,
                make_root_path=make_root_path,
                description=f"s3://{s3_bucket}/{root_folder}",
            )

        @staticmethod
        def local(local_dir: Path | str) -> "HybridPathedStorage":
            root_path = LocalPathWrapper(Path(local_dir))
            return HybridPathedStorage(
                root_path=root_path, storage_type=StorageType.LOCAL
            )

    @staticmethod
    def from_args(**storage_kwargs: Unpack[StorageKwargs]) -> "HybridPathedStorage":
        """
        Instantiate a HybridPathedStorage object from a set of keyword arguments.

        This method provides a generic interface for creating a storage instance using
        a dictionary of keyword arguments, rather than invoking the specific factory methods
        directly.

        Returns:
            HybridPathedStorage: An instance configured for the specified backend.
        """
        storage_backend = storage_kwargs["storage_backend"]
        match storage_backend:
            case StorageType.S3:
                assert "s3_bucket" in storage_kwargs, "s3_bucket must be provided"
                return HybridPathedStorage.Factory.s3(
                    s3_bucket=storage_kwargs["s3_bucket"],
                    s3_endpoint_url=storage_kwargs.get("s3_endpoint_url"),
                    s3_access_key_id=storage_kwargs.get("s3_access_key_id"),
                    s3_secret_access_key=storage_kwargs.get("s3_secret_access_key"),
                    s3_denylist_exempt=storage_kwargs.get("s3_denylist_exempt", False),
                    root_folder=storage_kwargs.get("root_folder") or "",
                )
            case StorageType.AZURE:
                assert "az_container_name" in storage_kwargs, (
                    "az_container_name must be provided"
                )
                az_container_name = storage_kwargs["az_container_name"]
                return HybridPathedStorage.Factory.azure(
                    az_connection_string=storage_kwargs.get("az_connection_string"),
                    az_container_name=az_container_name,
                    root_folder=storage_kwargs.get("root_folder") or "",
                )
            case StorageType.LOCAL:
                assert "local_dir" in storage_kwargs, "local_dir must be provided"
                return HybridPathedStorage.Factory.local(storage_kwargs["local_dir"])
            case _:
                raise ValueError(f"Unsupported storage backend: {storage_backend}")

    def __str__(self):
        if self._root_path is None:
            return f"{self.storage_type.value}://{self._description}"
        return f"{self.storage_type.value}://{self._root_path}"


class PathedStorageConnector(Connector, arbitrary_types_allowed=True):
    """Connector where all the keys are expected to be stringified relative paths.

    In theory they all work the same across all providers (s3, azure, localstorage, etc.) provided
    that `storage` implements CloudPath's augmented Pathlib API.
    """

    conn_type: str
    storage: HybridPathedStorage

    base_storage_kwargs: StorageKwargs
    # Refuse every write (push, delete): for storage this process may only read from.
    read_only: bool = False

    @staticmethod
    def from_storage_kwargs(
        conn_type: str,
        _validate_root_path: bool = True,
        _mkdir: bool = False,
        read_only: bool = False,
        **storage_kwargs: Unpack[StorageKwargs],
    ) -> "PathedStorageConnector":
        storage = HybridPathedStorage.from_args(**storage_kwargs)
        if _mkdir and not storage.root_path.exists():
            storage.root_path.mkdir(parents=True)
        if _validate_root_path:
            logger.info(f"validating {storage.root_path}")
            assert storage.root_path.exists(), (
                f"The root path {storage.root_path} doesn't exist"
            )

        # there is a case where we have to create a different storage object, ie uploading to s3
        # so we need to stash the kwargs
        return PathedStorageConnector(
            conn_type=conn_type,
            base_storage_kwargs=storage_kwargs,  # type: ignore
            storage=storage,
            read_only=read_only,
        )

    def _check_writable(self, key: str) -> None:
        if self.read_only:
            raise PermissionError(
                f"{self.conn_type} is read-only: refusing to write '{key}' in {self.storage}"
            )

    def push(self, key: str, **kwargs) -> dict:
        """Push a local file or directory to `key`.

        Storage is immutable: a push to a key that already exists (a file, or a folder with
        anything in it) raises ObjectExistsError, unless `overwrite=True`. The caller decides
        what may change: ingest's `--overwrite`, and lifecycle's disposable `builds/`."""
        self._check_writable(key)
        metadata = kwargs.get("metadata", {})
        merge = kwargs.get("merge", False)
        overwrite = kwargs.get("overwrite", False)

        source = kwargs.get("filepath")
        if source is None:
            raise ValueError("'filepath' must be provided to push")
        source_path = LocalPathWrapper(source)

        # One existence check per push: a folder push writes a whole new folder, so the
        # folder is what's checked, not each file in it.
        if not overwrite and self.exists(key):
            raise ObjectExistsError(
                f"{self.conn_type}: '{key}' already exists in {self.storage}. "
                "Storage is immutable: write a new key (e.g. a new version)."
            )

        # Leaky Abstraction Alert!
        # S3 file metadata goes on the client, so we have to instantiate a new one
        if self.storage.storage_type == StorageType.S3:
            dest_storage = HybridPathedStorage.Factory.s3(
                root_folder=self.base_storage_kwargs.get("root_folder") or "",
                s3_bucket=self.base_storage_kwargs["s3_bucket"],  # type: ignore
                s3_endpoint_url=self.base_storage_kwargs.get("s3_endpoint_url"),
                s3_access_key_id=self.base_storage_kwargs.get("s3_access_key_id"),
                s3_secret_access_key=self.base_storage_kwargs.get(
                    "s3_secret_access_key"
                ),
                s3_denylist_exempt=self.base_storage_kwargs.get(
                    "s3_denylist_exempt", False
                ),
                s3_file_metadata=metadata,
            )
        else:
            dest_storage = self.storage

        dest_path = dest_storage.root_path / key

        if source_path.is_dir():
            if dest_path.exists() and not merge:
                dest_path.rmtree()
            source_path.copytree(dest_path, merge=merge)
        else:
            dest_path.parent.mkdir(parents=True, exist_ok=True)
            if dest_path.exists():
                dest_path.unlink()
            source_path.copy(dest_path)

        # Set metadata for Azure blobs if needed. Unlike S3, you do this post-upload
        if dest_storage.storage_type == StorageType.AZURE and metadata:
            blob = dest_path.client.service_client.get_blob_client(  # type: ignore
                dest_path.container,  # type: ignore
                dest_path.blob,  # type: ignore
            )
            blob.set_blob_metadata(s3_metadata.for_write(metadata))

        return {"path": str(dest_path)}

    def delete(self, key: str, *, overwrite: bool = False) -> None:
        """Delete the file or folder at `key`. Refused unless `overwrite=True`: only a caller
        that owns disposable keys (whole builds) deletes."""
        self._check_writable(key)
        if not overwrite:
            raise ObjectExistsError(
                f"{self.conn_type}: refusing to delete '{key}' in {self.storage}. "
                "Storage is immutable."
            )
        path = self.storage.root_path / key
        if path.is_dir():
            path.rmtree()
        elif path.exists():
            path.unlink()

    def pull(self, key: str, destination_path: Path, **kwargs) -> dict:
        # Pull a file or directory from storage at key to local destination_path
        src_path = self.storage.root_path / key
        if not src_path.exists():
            raise FileNotFoundError(f"Source path {src_path} does not exist")
        if src_path.is_dir():
            src_path.copytree(destination_path)
        else:
            destination_path.parent.mkdir(parents=True, exist_ok=True)
            assert destination_path.parent.exists()
            src_path.copy(destination_path)
        return {"path": destination_path}

    def get_metadata(self, key: str) -> s3_metadata.ObjectMetadata:
        """Custom metadata; lookups ignore case and "-" vs "_" (see dcpy.utils.s3_metadata)."""
        # A local path has no client, and no custom metadata.
        client = getattr(self.storage.root_path, "client", None)
        if isinstance(client, AzureBlobClient):
            raw = client._get_metadata(self.storage.root_path / key).get("metadata", {})  # type: ignore
        elif isinstance(client, S3Client):
            raw = client._get_metadata(self.storage.root_path / key).get("extra", {})  # type: ignore
        else:
            raw = {}
        return s3_metadata.for_read(raw)

    def exists(self, key: str) -> bool:
        return (self.storage.root_path / key).exists()

    def check(
        self, timeout: float = checks.DEFAULT_TIMEOUT_SECONDS
    ) -> checks.CheckResult:
        """List one key under the root. On S3, DNS and TCP to the endpoint first, so a block
        shows which stage it's at. A missing root is still reachable: ok, and the detail says so."""
        root = self.storage.root_path
        if self.storage.storage_type == StorageType.S3:
            s3_client = root.client.client  # type: ignore[union-attr]
            endpoint = s3_client.meta.endpoint_url
            host, port = checks.host_port(endpoint)
            failed, _ = checks.check_tcp(host, port, timeout)
            if failed:
                return failed

            def list_one() -> str:
                prefix = root.key.strip("/")  # type: ignore[union-attr]
                found = s3_client.list_objects_v2(
                    Bucket=root.bucket,  # type: ignore[union-attr]
                    Prefix=f"{prefix}/" if prefix else "",
                    MaxKeys=1,
                ).get("KeyCount", 0)
                return f"{endpoint}: {root} {'listed' if found else 'is empty or not found'}"

            return checks.timed(list_one, stage="list")
        return checks.timed(
            lambda: f"{root} {'exists' if root.exists() else 'not found'}",
            stage="list",
        )

    def list_files(self, prefix: str = "") -> Iterator[tuple[str, datetime | None]]:
        """Every file under `prefix`, recursively, as (key relative to the root, last modified).

        On S3 this is one paginated listing of the whole prefix, rather than a call per folder.
        """
        root = self.storage.root_path
        if self.storage.storage_type == StorageType.S3:
            base = root.key.strip("/")  # type: ignore[union-attr]
            base = f"{base}/" if base else ""
            full_prefix = base + prefix.strip("/")
            if prefix.strip("/"):
                full_prefix += "/"
            pages = root.client.client.get_paginator("list_objects_v2").paginate(  # type: ignore[union-attr]
                Bucket=root.bucket,  # type: ignore[union-attr]
                Prefix=full_prefix,
            )
            for page in pages:
                for obj in page.get("Contents", []):
                    yield obj["Key"][len(base) :], obj.get("LastModified")
            return

        folder = root / prefix
        if not folder.exists():
            return
        root_str = str(root).rstrip("/")
        for path in folder.rglob("*"):
            if path.is_file():
                modified = (
                    datetime.fromtimestamp(path.stat().st_mtime, tz=timezone.utc)
                    if self.storage.storage_type == StorageType.LOCAL
                    else None
                )
                yield str(path)[len(root_str) :].lstrip("/"), modified

    def read_bytes(self, key: str) -> bytes:
        """A small file's contents. On S3 one GET, without going through the local cache."""
        path = self.storage.root_path / key
        if self.storage.storage_type == StorageType.S3:
            response = path.client.client.get_object(  # type: ignore[union-attr]
                Bucket=path.bucket,  # type: ignore[union-attr]
                Key=path.key,  # type: ignore[union-attr]
            )
            return response["Body"].read()
        return path.read_bytes()

    def get_subfolders(self, prefix: str) -> list[str]:
        # List subfolders under the given prefix
        folder = self.storage.root_path / prefix
        if not folder.exists() or not folder.is_dir():
            return []
        return [f.name for f in folder.iterdir() if f.is_dir()]

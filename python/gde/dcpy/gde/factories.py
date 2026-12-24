"""Factories for DCP's composite connectors (a storage connector wrapped in a datastore), taking
plain kwargs (dcpy.gde.registrations registers them)."""

from dcpy import configuration
from dcpy.connectors import ingest_datastore as ingest_datastore_
from dcpy.connectors.hybrid_pathed_storage import (
    PathedStorageConnector,
    S3Endpoint,
    StorageType,
)
from dcpy.lifecycle.stores.connectors import EdmConnector, PrivateConnector


def _s3(
    endpoint_url: str | None,
    access_key_id: str | None,
    secret_access_key: str | None,
    denylist_exempt: bool = False,
) -> S3Endpoint:
    """Only what's given; anything left out comes from the AWS_* environment."""
    s3: S3Endpoint = {}
    if denylist_exempt:
        assert endpoint_url and access_key_id and secret_access_key, (
            "a denylist-exempt connector needs its own endpoint and keys"
        )
        s3["s3_denylist_exempt"] = True
    if endpoint_url:
        s3["s3_endpoint_url"] = endpoint_url
    if access_key_id:
        s3["s3_access_key_id"] = access_key_id
    if secret_access_key:
        s3["s3_secret_access_key"] = secret_access_key
    return s3


def _storage(
    conn_type: str,
    bucket: str,
    root_folder: str,
    s3: S3Endpoint,
    read_only: bool = False,
) -> PathedStorageConnector:
    return PathedStorageConnector.from_storage_kwargs(
        conn_type=conn_type,
        storage_backend=StorageType.S3,
        s3_bucket=bucket,
        root_folder=root_folder,
        _validate_root_path=False,
        read_only=read_only,
        **s3,
    )


def ingest_datastore(
    *,
    conn_type: str,
    bucket: str,
    folder: str,
    root_folder: str = "",
    s3_endpoint_url: str | None = None,
    s3_access_key_id: str | None = None,
    s3_secret_access_key: str | None = None,
    s3_denylist_exempt: bool = False,
    read_only: bool = False,
) -> ingest_datastore_.Connector:
    """Ingest's archive at `bucket`/`root_folder`/`folder` (e.g. datasets/, raw/).

    `s3_denylist_exempt` lets it reach its own endpoint even if DCPY_S3_ENDPOINT_DENYLIST names
    it; it then needs its own endpoint and keys, so it can't fall back to the AWS_* ones.
    `read_only` refuses writes in the datastore and in its storage."""
    s3 = _s3(
        s3_endpoint_url, s3_access_key_id, s3_secret_access_key, s3_denylist_exempt
    )
    return ingest_datastore_.Connector(
        conn_type=conn_type,
        read_only=read_only,
        storage=_storage(
            conn_type,
            bucket,
            configuration.join_root_folder(root_folder, folder),
            s3,
            read_only=read_only,
        ),
    )


def private_datastore(
    *,
    conn_type: str,
    bucket: str,
    folder: str = "inbox",
    s3_endpoint_url: str | None = None,
    s3_access_key_id: str | None = None,
    s3_secret_access_key: str | None = None,
    s3_denylist_exempt: bool = False,
    read_only: bool = False,
) -> EdmConnector:
    """Private datasets at `bucket`/`folder`/<id>/<version>/: files other teams hand over, read
    by builds as they are (no config.json, not standardized by ingest). On Azure that's the
    inbox, recipes/inbox/; on DigitalOcean, edm-private/datasets/. `s3_denylist_exempt` and
    `read_only` as for ingest_datastore."""
    s3 = _s3(
        s3_endpoint_url, s3_access_key_id, s3_secret_access_key, s3_denylist_exempt
    )
    return PrivateConnector.create(
        storage=_storage(
            conn_type,
            bucket,
            configuration.normalize_root_folder(folder),
            s3,
            read_only=read_only,
        ),
        conn_type=conn_type,
    )

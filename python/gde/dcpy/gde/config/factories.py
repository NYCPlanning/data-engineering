"""Factories for DCP's composite connectors (a storage connector wrapped in a datastore), taking
plain kwargs so a config file can build them."""

from dcpy import configuration
from dcpy.connectors import ingest_datastore as ingest_datastore_
from dcpy.connectors.hybrid_pathed_storage import (
    PathedStorageConnector,
    S3Endpoint,
    StorageType,
)
from dcpy.lifecycle.stores.connectors import EdmConnector, PrivateConnector


def _s3(
    endpoint_url: str | None, access_key_id: str | None, secret_access_key: str | None
) -> S3Endpoint:
    """Only what's given; anything left out comes from the AWS_* environment."""
    s3: S3Endpoint = {}
    if endpoint_url:
        s3["s3_endpoint_url"] = endpoint_url
    if access_key_id:
        s3["s3_access_key_id"] = access_key_id
    if secret_access_key:
        s3["s3_secret_access_key"] = secret_access_key
    return s3


def _storage(
    conn_type: str, bucket: str, root_folder: str, s3: S3Endpoint
) -> PathedStorageConnector:
    return PathedStorageConnector.from_storage_kwargs(
        conn_type=conn_type,
        storage_backend=StorageType.S3,
        s3_bucket=bucket,
        root_folder=root_folder,
        _validate_root_path=False,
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
) -> ingest_datastore_.Connector:
    """Ingest's archive at `bucket`/`root_folder`/`folder` (e.g. datasets/, raw/)."""
    s3 = _s3(s3_endpoint_url, s3_access_key_id, s3_secret_access_key)
    return ingest_datastore_.Connector(
        conn_type=conn_type,
        storage=_storage(
            conn_type, bucket, configuration.join_root_folder(root_folder, folder), s3
        ),
    )


def private_datastore(
    *,
    conn_type: str,
    bucket: str,
    recipes_bucket: str,
    root_folder: str = "",
    s3_endpoint_url: str | None = None,
    s3_access_key_id: str | None = None,
    s3_secret_access_key: str | None = None,
) -> EdmConnector:
    """Private datasets at `bucket`/datasets/. When the private bucket is the recipes bucket
    (Azure has no edm-private), they sit under the recipes `root_folder` too."""
    s3 = _s3(s3_endpoint_url, s3_access_key_id, s3_secret_access_key)
    private_root = root_folder if bucket == recipes_bucket else ""
    return PrivateConnector.create(
        storage=_storage(
            conn_type,
            bucket,
            configuration.join_root_folder(private_root, "datasets"),
            s3,
        ),
        conn_type=conn_type,
    )

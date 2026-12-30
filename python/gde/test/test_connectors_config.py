import pytest

from dcpy import configuration
from dcpy.connectors.ingest_datastore import Connector as IngestDatastore
from dcpy.lifecycle import config, connector_registry
from dcpy.lifecycle.builds import connector as builds_connector
from dcpy.lifecycle.ingest import connectors as ingest_connectors
from dcpy.lifecycle.stores.connectors import EdmConnector
from dcpy.utils.s3 import S3ConfigError

DO_NAME = "do.edm.recipes.datasets"
DO_ENDPOINT = "https://nyc3.digitaloceanspaces.com"
DO_ENV = {
    "DO_S3_ACCESS_KEY_ID": "do-id",
    "DO_S3_SECRET_ACCESS_KEY": "do-secret",
}

ROOT_FOLDER_VARS = [
    "RECIPES_BUCKET_ROOT_FOLDER",
    "PRIVATE_BUCKET",
    "INBOX_ROOT_FOLDER",
    "DO_S3_ENDPOINT",
    "DO_RECIPES_BUCKET",
]


@pytest.fixture
def registry(monkeypatch):
    """Rebuild the registry (dcpy.gde.setup()'s) from the current env; restore the defaults
    afterwards."""
    for var in [*DO_ENV, *ROOT_FOLDER_VARS, *config.CONNECTOR_ENV_VARS.values()]:
        monkeypatch.delenv(var, raising=False)
    # a default S3 endpoint and keys, so building a storage connector's client works anywhere
    monkeypatch.setenv("AWS_S3_ENDPOINT", "https://s3.example.test")
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "test-id")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "test-secret")
    monkeypatch.delenv("DCPY_S3_ENDPOINT_DENYLIST", raising=False)

    def rebuild():
        connector_registry.reload()
        return connector_registry.connectors

    yield rebuild
    monkeypatch.undo()
    connector_registry.reload()


def _s3_client(conn: IngestDatastore | EdmConnector):
    return conn.storage.storage.root_path.client.client


def test_do_connector_always_registered(registry):
    names = set(registry().list_registered())
    assert {DO_NAME, "edm.recipes.datasets"} <= names


def test_do_connector_needs_its_own_keys(registry):
    """Registered always, but it never falls back to the AWS_* keys."""
    conns = registry()
    assert DO_NAME in conns.list_registered()
    with pytest.raises(Exception, match="DO_S3_ACCESS_KEY_ID isn't set"):
        conns[DO_NAME]


def test_do_connector_uses_its_own_endpoint_and_keys(registry, monkeypatch):
    for k, v in DO_ENV.items():
        monkeypatch.setenv(k, v)
    conn = registry()[DO_NAME]
    assert isinstance(conn, IngestDatastore) and conn.read_only
    client = _s3_client(conn)
    assert client.meta.endpoint_url == DO_ENDPOINT
    creds = client._request_signer._credentials
    assert (creds.access_key, creds.secret_key) == ("do-id", "do-secret")
    # DigitalOcean's layout: datasets/ at the bucket root, whatever RECIPES_BUCKET_ROOT_FOLDER says
    assert _root(conn) == "s3://edm-recipes/datasets"


def test_do_connector_is_exempt_from_the_denylist(registry, monkeypatch):
    monkeypatch.setenv("DCPY_S3_ENDPOINT_DENYLIST", "nyc3.digitaloceanspaces.com")
    for k, v in DO_ENV.items():
        monkeypatch.setenv(k, v)
    conns = registry()
    assert _s3_client(conns[DO_NAME]).meta.endpoint_url == DO_ENDPOINT
    # ...and nothing else is: an edm.* connector pointed at DigitalOcean is still refused.
    monkeypatch.setenv("AWS_S3_ENDPOINT", DO_ENDPOINT)
    with pytest.raises(S3ConfigError, match="DCPY_S3_ENDPOINT_DENYLIST"):
        conns["edm.recipes.datasets"].storage.exists("x")


def test_do_connector_is_read_only(registry, monkeypatch, tmp_path):
    for k, v in DO_ENV.items():
        monkeypatch.setenv(k, v)
    conn = registry()[DO_NAME]
    with pytest.raises(PermissionError, match="read-only"):
        conn.push_versioned("x", "v1", filepath=tmp_path / "x.parquet", config=None)


def test_default_connectors_use_the_aws_env(registry, monkeypatch):
    for k, v in DO_ENV.items():
        monkeypatch.setenv(k, v)
    client = _s3_client(registry()["edm.recipes.datasets"])
    assert client.meta.endpoint_url == "https://s3.example.test"
    assert client._request_signer._credentials.access_key == "test-id"


@pytest.mark.parametrize(
    "getter, env_var, default",
    [
        (
            builds_connector.get_recipes_default_connector,
            "DCPY_RECIPES_CONNECTOR",
            "edm.recipes.datasets",
        ),
        (
            builds_connector.get_builds_default_connector,
            "DCPY_BUILDS_CONNECTOR",
            "edm.publishing.builds",
        ),
        (
            builds_connector.get_drafts_default_connector,
            "DCPY_DRAFTS_CONNECTOR",
            "edm.publishing.drafts",
        ),
        (
            builds_connector.get_published_default_connector,
            "DCPY_PUBLISHED_CONNECTOR",
            "edm.publishing.published",
        ),
        (
            builds_connector.get_plan_default_connector,
            "DCPY_PLAN_CONNECTOR",
            "edm.publishing.plan",
        ),
        (
            ingest_connectors.get_raw_datastore_connector,
            "DCPY_INGEST_RAW_CONNECTOR",
            "edm.recipes.raw_datasets",
        ),
        (
            ingest_connectors.get_processed_datastore_connector,
            "DCPY_INGEST_DATASETS_CONNECTOR",
            "edm.recipes.datasets",
        ),
    ],
)
def test_env_var_overrides_connector(registry, monkeypatch, getter, env_var, default):
    conns = registry()
    assert getter() is conns[default]

    conns.register(conns[default], conn_type=f"other.{default}")
    monkeypatch.setenv(env_var, f"other.{default}")
    assert getter() is conns[f"other.{default}"]


RECIPES = configuration.RECIPES_BUCKET


def _root(conn) -> str:
    return str(conn.storage.storage.root_path)


def test_default_root_folders(registry):
    """Azure's layout: datasets/ and raw/ under ingest/, private datasets in the inbox
    beside it."""
    conns = registry()
    assert _root(conns["edm.recipes.datasets"]) == f"s3://{RECIPES}/ingest/datasets"
    assert _root(conns["edm.recipes.raw_datasets"]) == f"s3://{RECIPES}/ingest/raw"
    assert _root(conns["edm.private"]) == f"s3://{RECIPES}/inbox"


@pytest.mark.parametrize(
    "root, expected", [("other", "other/"), ("/other/", "other/"), ("", "")]
)
def test_recipes_root_folder(registry, monkeypatch, root, expected):
    monkeypatch.setenv("RECIPES_BUCKET_ROOT_FOLDER", root)
    conns = registry()
    assert _root(conns["edm.recipes.datasets"]) == f"s3://{RECIPES}/{expected}datasets"
    assert _root(conns["edm.recipes.raw_datasets"]) == f"s3://{RECIPES}/{expected}raw"
    # the inbox isn't under the ingest root
    assert _root(conns["edm.private"]) == f"s3://{RECIPES}/inbox"


def test_private_bucket(registry, monkeypatch):
    """A bucket of its own (DigitalOcean's edm-private): datasets/ at its root."""
    monkeypatch.setenv("PRIVATE_BUCKET", "elsewhere")
    assert _root(registry()["edm.private"]) == "s3://elsewhere/datasets"


def test_private_in_inbox_root_folder(registry, monkeypatch):
    monkeypatch.setenv("INBOX_ROOT_FOLDER", "/handed/over/")
    assert _root(registry()["edm.private"]) == f"s3://{RECIPES}/handed/over"


@pytest.mark.parametrize(
    "inbox_root, key",
    [
        (None, "inbox/zap/26/a.csv"),  # Azure: recipes/inbox/
        ("/handed/over/", "handed/over/zap/26/a.csv"),
    ],
)
def test_inbox_source_reads_the_recipes_bucket_inbox(
    registry, monkeypatch, tmp_path, inbox_root, key
):
    """`type: inbox` template sources name no bucket: the key is relative to the inbox."""
    from dcpy.connectors.s3 import S3Connector
    from dcpy.gde import registrations

    if inbox_root is not None:
        monkeypatch.setenv("INBOX_ROOT_FOLDER", inbox_root)
    inbox = registry()["inbox", S3Connector]
    assert inbox.locate("zap/26/a.csv") == (RECIPES, key)
    with pytest.raises(Exception, match="cannot provide bucket"):
        inbox.locate("zap/26/a.csv", bucket="edm-recipes")
    pulled = []
    monkeypatch.setattr(
        "dcpy.connectors.s3.s3.download_file",
        lambda bucket, key, path: pulled.append((bucket, key)) or path,
    )
    inbox.pull("zap/26/a.csv", tmp_path / "a.csv")
    assert pulled == [(RECIPES, key)]
    # Azure's bucket when RECIPES_BUCKET is unset, never an edm-* one
    monkeypatch.delenv("RECIPES_BUCKET")
    assert registrations.recipes_bucket() == "recipes"


@pytest.mark.parametrize(
    "private_bucket, key",
    [
        # Azure: the recipes bucket's inbox
        (None, "inbox/private_ds/26c/outputs.zip"),
        # a bucket of its own, as DigitalOcean's edm-private: datasets/ at its root
        ("edm-private", "datasets/private_ds/26c/outputs.zip"),
    ],
)
def test_recipe_input_from_edm_private(
    registry, monkeypatch, tmp_path, private_bucket, key
):
    """A recipe input with `source: edm.private` pulls from where the private store sits."""
    from moto import mock_aws

    from dcpy.lifecycle.builds.models import InputDataset
    from dcpy.utils import s3

    monkeypatch.setenv("AWS_S3_ENDPOINT", "https://az.test")
    monkeypatch.setenv("AWS_DEFAULT_REGION", "us-east-1")
    if private_bucket:
        monkeypatch.setenv("PRIVATE_BUCKET", private_bucket)
    bucket = private_bucket or RECIPES
    with mock_aws():
        s3.client().create_bucket(Bucket=bucket)
        s3.client().put_object(Bucket=bucket, Key=key, Body=b"zip")
        conns = registry()
        ds = InputDataset(id="private_ds", version="26c", source="edm.private")
        pulled = conns[ds.source].pull(
            ds.id, version=ds.version, destination_path=tmp_path / ds.id / ds.version
        )
        assert (pulled["path"] / "outputs.zip").read_bytes() == b"zip"

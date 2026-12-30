from pathlib import Path

import pytest

from dcpy.connectors.hybrid_pathed_storage import (
    HybridPathedStorage,
    LocalPathWrapper,
    ObjectExistsError,
    PathedStorageConnector,
    StorageType,
)
from dcpy.utils.s3 import S3ConfigError


def test_copytree_default_replaces_existing_contents(tmp_path: Path):
    source = tmp_path / "source"
    source.mkdir()
    (source / "a.txt").write_text("a")

    target = tmp_path / "target"
    target.mkdir()
    (target / "stale.txt").write_text("stale")

    LocalPathWrapper(source).copytree(target)

    assert (target / "a.txt").read_text() == "a"
    assert not (target / "stale.txt").exists()


def test_copytree_merge_keeps_existing_unrelated_files(tmp_path: Path):
    source = tmp_path / "source"
    source.mkdir()
    (source / "a.txt").write_text("a")

    target = tmp_path / "target"
    target.mkdir()
    (target / "b.txt").write_text("b")

    LocalPathWrapper(source).copytree(target, merge=True)

    assert (target / "a.txt").read_text() == "a"
    assert (target / "b.txt").read_text() == "b"


def test_copytree_merge_overwrites_same_named_files(tmp_path: Path):
    source = tmp_path / "source"
    source.mkdir()
    (source / "a.txt").write_text("new")

    target = tmp_path / "target"
    target.mkdir()
    (target / "a.txt").write_text("old")

    LocalPathWrapper(source).copytree(target, merge=True)

    assert (target / "a.txt").read_text() == "new"


def test_two_merged_copytrees_both_survive(tmp_path: Path):
    """Mirrors uploading dataset_files/ then attachments/ into the same build folder."""
    dataset_files = tmp_path / "dataset_files"
    dataset_files.mkdir()
    (dataset_files / "green_fast_track.gdb.zip").write_text("gdb")

    attachments = tmp_path / "attachments"
    attachments.mkdir()
    (attachments / "source_data_versions.csv").write_text("csv")

    target = tmp_path / "build"
    target.mkdir()

    LocalPathWrapper(dataset_files).copytree(target)
    LocalPathWrapper(attachments).copytree(target, merge=True)

    assert (target / "green_fast_track.gdb.zip").read_text() == "gdb"
    assert (target / "source_data_versions.csv").read_text() == "csv"


def _s3_client(storage: HybridPathedStorage):
    return storage.root_path.client.client  # type: ignore[attr-defined]


@pytest.fixture
def s3_env(monkeypatch):
    monkeypatch.setenv("AWS_S3_ENDPOINT", "https://s3.example.test")
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "env-id")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "env-secret")
    monkeypatch.delenv("DCPY_S3_ENDPOINT_DENYLIST", raising=False)


def test_s3_storage_defaults_to_configured_endpoint(s3_env):
    storage = HybridPathedStorage.Factory.s3(s3_bucket="bucket")
    assert _s3_client(storage).meta.endpoint_url == "https://s3.example.test"


def test_s3_storage_explicit_endpoint_and_keys_win(s3_env):
    storage = HybridPathedStorage.from_args(
        storage_backend=StorageType.S3,
        s3_bucket="bucket",
        s3_endpoint_url="https://other.example.test",
        s3_access_key_id="explicit-id",
        s3_secret_access_key="explicit-secret",
    )
    client = _s3_client(storage)
    assert client.meta.endpoint_url == "https://other.example.test"
    creds = client._request_signer._credentials
    assert (creds.access_key, creds.secret_key) == ("explicit-id", "explicit-secret")


def test_s3_storage_is_lazy_without_endpoint(monkeypatch):
    """Connectors are built at import, so a missing endpoint only fails on use."""
    monkeypatch.delenv("AWS_S3_ENDPOINT", raising=False)
    # credentials set, so the missing endpoint is what fails (not the order tests run in)
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "testing")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "testing")
    conn = PathedStorageConnector.from_storage_kwargs(
        conn_type="test",
        storage_backend=StorageType.S3,
        s3_bucket="bucket",
        root_folder="datasets",
        _validate_root_path=False,
    )
    assert str(conn.storage) == "s3://s3://bucket/datasets"
    with pytest.raises(S3ConfigError, match="AWS_S3_ENDPOINT is not set"):
        conn.exists("anything")


@pytest.mark.parametrize("explicit", [None, "https://nyc3.digitaloceanspaces.com"])
def test_s3_storage_refuses_denylisted_endpoint(s3_env, monkeypatch, explicit):
    monkeypatch.setenv("AWS_S3_ENDPOINT", "https://nyc3.digitaloceanspaces.com")
    monkeypatch.setenv("DCPY_S3_ENDPOINT_DENYLIST", "nyc3.digitaloceanspaces.com")
    storage = HybridPathedStorage.Factory.s3(
        s3_bucket="bucket", s3_endpoint_url=explicit
    )
    with pytest.raises(S3ConfigError, match="DCPY_S3_ENDPOINT_DENYLIST"):
        storage.root_path


def test_s3_push_writes_azure_safe_metadata(create_buckets, tmp_path: Path):
    from dcpy.utils import s3

    from .conftest import TEST_BUCKET

    (tmp_path / "f.txt").write_text("x")
    conn = PathedStorageConnector.from_storage_kwargs(
        conn_type="test",
        storage_backend=StorageType.S3,
        s3_bucket=TEST_BUCKET,
        root_folder="root",
        _validate_root_path=False,
    )
    conn.push("f.txt", filepath=tmp_path / "f.txt", metadata={"date-created": "d"})

    raw = s3.client().head_object(Bucket=TEST_BUCKET, Key="root/f.txt")["Metadata"]
    assert raw == {"date_created": "d"}
    md = conn.get_metadata("f.txt")
    assert md["date-created"] == md["Date_Created"] == "d"


# Immutability


def _local_conn(root: Path) -> PathedStorageConnector:
    root.mkdir(exist_ok=True)
    return PathedStorageConnector.from_storage_kwargs(
        conn_type="test", storage_backend=StorageType.LOCAL, local_dir=root
    )


def _src(tmp_path: Path, content: str) -> Path:
    d = tmp_path / f"src_{content}"
    d.mkdir()
    (d / "f.txt").write_text(content)
    return d


def test_push_refuses_an_existing_file(tmp_path: Path):
    conn = _local_conn(tmp_path / "store")
    first, second = _src(tmp_path, "1"), _src(tmp_path, "2")
    conn.push("a/f.txt", filepath=first / "f.txt")
    with pytest.raises(ObjectExistsError, match="'a/f.txt' already exists"):
        conn.push("a/f.txt", filepath=second / "f.txt")
    assert (tmp_path / "store/a/f.txt").read_text() == "1"


@pytest.mark.parametrize("merge", [False, True])
def test_push_refuses_an_existing_folder(tmp_path: Path, merge: bool):
    conn = _local_conn(tmp_path / "store")
    conn.push("v1", filepath=_src(tmp_path, "1"))
    with pytest.raises(ObjectExistsError, match="'v1' already exists"):
        conn.push("v1", filepath=_src(tmp_path, "2"), merge=merge)
    assert (tmp_path / "store/v1/f.txt").read_text() == "1"


def test_push_with_overwrite_replaces(tmp_path: Path):
    conn = _local_conn(tmp_path / "store")
    conn.push("v1", filepath=_src(tmp_path, "1"))
    conn.push("v1/f.txt", filepath=_src(tmp_path, "2") / "f.txt", overwrite=True)
    assert (tmp_path / "store/v1/f.txt").read_text() == "2"
    conn.push("v1", filepath=_src(tmp_path, "3"), overwrite=True)
    assert (tmp_path / "store/v1/f.txt").read_text() == "3"


def test_push_to_a_new_key_beside_existing_ones(tmp_path: Path):
    conn = _local_conn(tmp_path / "store")
    conn.push("p/v1", filepath=_src(tmp_path, "1"))
    conn.push("p/v2", filepath=_src(tmp_path, "2"))
    assert (tmp_path / "store/p/v1/f.txt").read_text() == "1"


def test_delete_needs_overwrite(tmp_path: Path):
    conn = _local_conn(tmp_path / "store")
    conn.push("v1", filepath=_src(tmp_path, "1"))
    with pytest.raises(ObjectExistsError, match="refusing to delete 'v1'"):
        conn.delete("v1")
    assert conn.exists("v1")
    conn.delete("v1", overwrite=True)
    assert not conn.exists("v1")


def test_read_only_refuses_push_and_delete(tmp_path: Path):
    writable = _local_conn(tmp_path / "store")
    writable.push("v1", filepath=_src(tmp_path, "1"))
    conn = PathedStorageConnector.from_storage_kwargs(
        conn_type="ro",
        storage_backend=StorageType.LOCAL,
        local_dir=tmp_path / "store",
        read_only=True,
    )
    with pytest.raises(PermissionError, match="ro is read-only"):
        conn.push("v2", filepath=_src(tmp_path, "2"))
    with pytest.raises(PermissionError, match="ro is read-only"):
        conn.push("v1", filepath=_src(tmp_path, "3"), overwrite=True)
    with pytest.raises(PermissionError, match="ro is read-only"):
        conn.delete("v1", overwrite=True)
    assert not conn.exists("v2")
    assert (tmp_path / "store/v1/f.txt").read_text() == "1"
    # reads still work
    conn.pull("v1", tmp_path / "pulled")
    assert (tmp_path / "pulled/f.txt").read_text() == "1"


def test_s3_push_refuses_an_existing_key(create_buckets, tmp_path: Path):
    from .conftest import TEST_BUCKET

    conn = PathedStorageConnector.from_storage_kwargs(
        conn_type="test",
        storage_backend=StorageType.S3,
        s3_bucket=TEST_BUCKET,
        root_folder="root",
        _validate_root_path=False,
    )
    conn.push("v1", filepath=_src(tmp_path, "1"))
    with pytest.raises(ObjectExistsError):
        conn.push("v1", filepath=_src(tmp_path, "2"))
    with pytest.raises(ObjectExistsError):
        conn.push("v1/f.txt", filepath=_src(tmp_path, "3") / "f.txt")

import shutil
from contextlib import contextmanager
from pathlib import Path
from types import SimpleNamespace

import pytest

import dcpy.product_metadata.models.metadata.product as md
from dcpy.connectors import filesystem
from dcpy.connectors.registry import ConnectorRegistry
from dcpy.connectors.s3 import S3Connector
from dcpy.connectors.sftp import SFTPConnector
from dcpy.lifecycle import distribute
from dcpy.lifecycle.distribute import storage
from dcpy.utils import s3
from dcpy.utils.sftp import SFTPServer

TEST_BUCKET = "test-bucket"
PRODUCT, DATASET, VERSION = "colp", "colp", "24c"

METADATA = md.Metadata.model_validate(
    {
        "id": DATASET,
        "attributes": {"display_name": "COLP", "each_row_is_a": "Property"},
        "files": [
            {"file": {"id": "primary_csv", "filename": "colp.csv", "type": "csv"}},
            # a zip the recipe's package section makes (`archive:`), a file like any other
            {"file": {"id": "csv_zip", "filename": "colp_csv.zip", "type": "zip"}},
            {
                "file": {
                    "id": "readme",
                    "filename": "colp_readme.pdf",
                    "is_metadata": True,
                }
            },
        ],
        "destinations": [
            {
                "id": "listed",
                "type": "storage",
                "custom": {"connector": "store", "path": "out/{product}/{version}"},
                "files": [
                    {
                        "id": "primary_csv",
                        "file_overrides": {"filename": "colp_24c.csv"},
                    },
                    {"id": "readme"},
                    {"id": "csv_zip"},
                ],
            },
            {"id": "whole", "type": "storage", "custom": {"connector": "store"}},
            {"id": "unregistered", "type": "storage", "custom": {"connector": "nope"}},
        ],
    }
)

# key written -> its file in the package
LISTED = {
    "out/colp/24c/colp_24c.csv": "dataset_files/colp.csv",
    "out/colp/24c/colp_readme.pdf": "attachments/colp_readme.pdf",
    "out/colp/24c/colp_csv.zip": "dataset_files/colp_csv.zip",
}
WHOLE = {
    f"colp/24c/colp/{rel}": rel
    for rel in [
        "attachments/colp_readme.pdf",
        "dataset_files/colp.csv",
        "dataset_files/colp_csv.zip",
        "metadata.yml",
    ]
}


@pytest.fixture
def package(tmp_path) -> Path:
    path = tmp_path / "package"
    for rel in [
        "attachments/colp_readme.pdf",
        "dataset_files/colp.csv",
        "dataset_files/colp_csv.zip",
        "metadata.yml",
    ]:
        (path / rel).parent.mkdir(parents=True, exist_ok=True)
        (path / rel).write_text(f"contents of {rel}")
    return path


def _push(conn, package, destination_id, **kwargs) -> dict:
    registry: ConnectorRegistry = ConnectorRegistry()
    registry.register(conn, conn_type="store")
    return storage.push(
        connectors=registry,
        metadata=METADATA,
        product=PRODUCT,
        dataset=DATASET,
        destination_id=destination_id,
        version=VERSION,
        package_path=package,
        **kwargs,
    )


def _assert_pulls_back(conn, package, tmp_path, keys: dict[str, str]):
    """Every key pulls back through the same connector, with the package file's contents."""
    for key, source in keys.items():
        pulled = tmp_path / "pulled" / key
        pulled.parent.mkdir(parents=True, exist_ok=True)
        conn.pull(key=key, destination_path=pulled)
        assert pulled.read_text() == (package / source).read_text(), key


def test_listed_files_to_filesystem(package, tmp_path):
    conn = filesystem.Connector(path=tmp_path / "remote")
    result = _push(conn, package, "listed")

    assert result == {"connector": "store", "keys": list(LISTED)}
    written = sorted(
        p.relative_to(tmp_path / "remote").as_posix()
        for p in (tmp_path / "remote").rglob("*")
        if p.is_file()
    )
    assert written == sorted(LISTED)
    _assert_pulls_back(conn, package, tmp_path, LISTED)


def test_whole_package_to_filesystem(package, tmp_path):
    conn = filesystem.Connector(path=tmp_path / "remote")
    assert _push(conn, package, "whole")["keys"] == list(WHOLE)
    _assert_pulls_back(conn, package, tmp_path, WHOLE)


def test_redistributing_overwrites(package, tmp_path):
    conn = filesystem.Connector(path=tmp_path / "remote")
    _push(conn, package, "whole")
    (package / "metadata.yml").write_text("contents of metadata.yml, v2")
    _push(conn, package, "whole", publish=True)  # publish: no-op for storage
    assert (
        tmp_path / "remote/colp/24c/colp/metadata.yml"
    ).read_text() == "contents of metadata.yml, v2"


@pytest.mark.parametrize(
    "destination_id, expected",
    [
        ("listed", ["out/colp/24c/colp_readme.pdf"]),
        (
            "whole",
            [
                "colp/24c/colp/attachments/colp_readme.pdf",
                "colp/24c/colp/metadata.yml",
            ],
        ),
    ],
)
def test_metadata_only(package, tmp_path, destination_id, expected):
    conn = filesystem.Connector(path=tmp_path / "remote")
    assert _push(conn, package, destination_id, metadata_only=True)["keys"] == expected


def test_missing_file_writes_nothing(package, tmp_path):
    (package / "dataset_files/colp_csv.zip").unlink()
    conn = filesystem.Connector(path=tmp_path / "remote")
    with pytest.raises(FileNotFoundError, match="colp_csv.zip"):
        _push(conn, package, "listed")
    assert not (tmp_path / "remote").exists()


def test_s3(create_buckets, package, tmp_path):
    conn = S3Connector(bucket=TEST_BUCKET, prefix="dist/")
    _push(conn, package, "listed")

    found = sorted(
        o["Key"]
        for o in s3.client().list_objects_v2(Bucket=TEST_BUCKET)["Contents"]
        if o["Key"].startswith("dist/")
    )
    assert found == sorted(f"dist/{k}" for k in LISTED)
    _assert_pulls_back(conn, package, tmp_path, LISTED)


class FakeSFTPClient:
    """The paramiko SFTPClient calls SFTPServer makes, against a local folder. Like a real
    server, `put` fails when the remote folder doesn't exist."""

    def __init__(self, root: Path):
        self.root = root

    def _local(self, remote: str) -> Path:
        return self.root / remote.lstrip("/")

    def stat(self, path: str):
        if not self._local(path).exists():
            raise FileNotFoundError(path)
        return SimpleNamespace()

    def mkdir(self, path: str):
        self._local(path).mkdir()

    def put(self, localpath: str, remotepath: str, confirm: bool = True):
        target = self._local(remotepath)
        if not target.parent.is_dir():
            raise FileNotFoundError(remotepath)
        shutil.copy(localpath, target)

    def get(self, remotepath: str, localpath: str, **kwargs):
        shutil.copy(self._local(remotepath), localpath)


def test_sftp(monkeypatch, package, tmp_path):
    remote = tmp_path / "sftp"
    remote.mkdir()

    @contextmanager
    def connection(self):
        yield FakeSFTPClient(remote)

    monkeypatch.setattr(SFTPServer, "_connection", connection)
    conn = SFTPConnector(
        hostname="sftp.example.test", username="user", password="pw", port=22
    )
    _push(conn, package, "listed")

    written = sorted(
        p.relative_to(remote).as_posix() for p in remote.rglob("*") if p.is_file()
    )
    assert written == sorted(LISTED)
    _assert_pulls_back(conn, package, tmp_path, LISTED)


@pytest.fixture
def distribute_with(monkeypatch, tmp_path):
    org_md = SimpleNamespace(
        product=lambda _: SimpleNamespace(dataset=lambda _: METADATA)
    )
    monkeypatch.setattr(distribute.product_metadata, "load", lambda **_: org_md)
    registry: ConnectorRegistry = ConnectorRegistry()
    registry.register(filesystem.Connector(path=tmp_path / "remote"), conn_type="store")
    monkeypatch.setattr(distribute, "connectors", registry)

    def run(destination_id, package):
        return distribute.to_dataset_destination(
            product=PRODUCT,
            dataset=DATASET,
            version=VERSION,
            destination_id=destination_id,
            package_path=package,
            publish=False,
            metadata_only=False,
        )

    return run


def test_distribute_dispatches_storage(distribute_with, package, tmp_path):
    result = distribute_with("whole", package)
    assert result.success, result.result_details
    assert (tmp_path / "remote/colp/24c/colp/dataset_files/colp.csv").is_file()


def test_distribute_unregistered_connector_fails(distribute_with, package):
    result = distribute_with("unregistered", package)
    assert not result.success
    assert "No registered connector named: nope" in result.result_details

import json
import os
from pathlib import Path

import pytest
from pydantic import BaseModel

from dcpy.connectors.hybrid_pathed_storage import PathedStorageConnector, StorageType
from dcpy.connectors.ingest_datastore import Connector as IngestDatastoreConnector

TEST_OUTPUT = Path(__file__).parent / "resources" / "test_dataset.parquet"


class _Config(BaseModel):
    id: str
    version: str


DOWNSTREAM_DATASET_1 = _Config(id="test_dataset", version="20250926")


@pytest.fixture
def connector(tmp_path):
    return IngestDatastoreConnector(
        storage=PathedStorageConnector.from_storage_kwargs(
            conn_type="test_ingest_datastore.local",
            storage_backend=StorageType.LOCAL,
            local_dir=Path(tmp_path),
            _validate_root_path=True,
        )
    )


def test_push_writes_no_pointer_folder(
    connector: IngestDatastoreConnector, tmp_path: Path
):
    ds = DOWNSTREAM_DATASET_1
    connector.push_versioned(
        key=ds.id, version=ds.version, config=ds, filepath=TEST_OUTPUT
    )
    assert [p.name for p in (tmp_path / ds.id).iterdir()] == [ds.version]


def _archive(tmp_path: Path, key: str, version: str, run_timestamp: str | None):
    folder = tmp_path / key / version
    folder.mkdir(parents=True)
    config: dict = {"id": key, "version": version}
    if run_timestamp:
        config["transformation"] = {"run_details": {"timestamp": run_timestamp}}
    (folder / "config.json").write_text(json.dumps(config))
    (folder / f"{key}.parquet").write_text("data")


def test_latest_is_most_recently_archived(
    connector: IngestDatastoreConnector, tmp_path: Path
):
    """An older version re-archived last is latest, whatever its version says."""
    _archive(tmp_path, "ds", "20260101", "2026-01-01T09:00:00-05:00")
    _archive(tmp_path, "ds", "20260301", "2026-03-01T09:00:00-05:00")
    _archive(tmp_path, "ds", "20250601", "2026-04-01T09:00:00-04:00")
    assert connector.get_latest_version("ds") == "20250601"


def test_latest_skips_legacy_pointer_and_library_folders(
    connector: IngestDatastoreConnector, tmp_path: Path
):
    """DigitalOcean's `latest/` (and set-aside library archives) aren't versions, even when
    they're the newest thing in the folder."""
    _archive(tmp_path, "ds", "20260101", "2026-01-01T09:00:00-05:00")
    _archive(tmp_path, "ds", "latest", "2027-01-01T09:00:00-05:00")
    _archive(tmp_path, "ds", "20260101_library", "2027-01-01T09:00:00-05:00")
    assert connector.list_versions("ds") == ["20260101"]
    assert connector.get_latest_version("ds") == "20260101"


def test_latest_falls_back_to_file_dates(
    connector: IngestDatastoreConnector, tmp_path: Path
):
    """Without a run timestamp in config.json, the file's last-modified time decides."""
    _archive(tmp_path, "ds", "b", None)
    _archive(tmp_path, "ds", "a", None)
    os.utime(tmp_path / "ds" / "b" / "config.json", (1_000_000, 1_000_000))
    assert connector.get_latest_version("ds") == "a"


def test_latest_without_versions(connector: IngestDatastoreConnector):
    with pytest.raises(LookupError, match="No archived versions"):
        connector.get_latest_version("missing")


def test_overwrite_sets_library_archive_aside(
    connector: IngestDatastoreConnector, tmp_path: Path
):
    """Overwriting a library-era version moves library's files to `<version>_library/`.

    Builds pick a file type from the version's folder, so a library `.sql` left beside the
    new parquet would win.
    """
    ds = DOWNSTREAM_DATASET_1
    versioned = tmp_path / ds.id / ds.version
    versioned.mkdir(parents=True)
    library_files = {
        "config.json": '{"dataset": {"name": "leftover"}}',
        "config.yml": "dataset:\n  name: leftover\n",
        f"{ds.id}.parquet": "library parquet",
        f"{ds.id}.sql": "-- archived by library",
    }
    for name, text in library_files.items():
        (versioned / name).write_text(text)

    connector.push_versioned(
        key=ds.id, version=ds.version, config=ds, filepath=TEST_OUTPUT, overwrite=True
    )

    assert sorted(p.name for p in versioned.iterdir()) == [
        "config.json",
        TEST_OUTPUT.name,
    ]
    set_aside = tmp_path / ds.id / f"{ds.version}_library"
    assert {p.name: p.read_text() for p in set_aside.iterdir()} == library_files


def test_overwrite_replaces_an_ingest_archive(
    connector: IngestDatastoreConnector, tmp_path: Path
):
    ds = DOWNSTREAM_DATASET_1
    connector.push_versioned(
        key=ds.id, version=ds.version, config=ds, filepath=TEST_OUTPUT
    )
    versioned = tmp_path / ds.id / ds.version
    (versioned / "stray.csv").write_text("a\n1\n")

    connector.push_versioned(
        key=ds.id, version=ds.version, config=ds, filepath=TEST_OUTPUT, overwrite=True
    )

    assert sorted(p.name for p in versioned.iterdir()) == [
        "config.json",
        TEST_OUTPUT.name,
    ]
    assert not (tmp_path / ds.id / f"{ds.version}_library").exists()


def test_pull_versioned_reuses_local_copy(
    connector: IngestDatastoreConnector, tmp_path: Path
):
    src = tmp_path / "ds" / "v1" / "data.csv"
    src.parent.mkdir(parents=True)
    src.write_text("a\n1\n")
    dest = tmp_path / "local"

    first = connector.pull_versioned("ds", "v1", dest, filename="data.csv")
    assert first["path"].read_text() == "a\n1\n"
    assert not (dest / "data.csv.partial").exists()

    src.write_text("changed\n")  # a second pull must not go back to storage
    second = connector.pull_versioned("ds", "v1", dest, filename="data.csv")
    assert second["path"] == first["path"]
    assert second["path"].read_text() == "a\n1\n"


ARCHIVE_KEYS = [
    "ds_a/20260101/ds_a.parquet",
    "ds_a/20260101/config.json",
    "ds_a/20260201/config.json",
    "ds_a/latest/config.json",
    "ds_a/20250101_library/config.json",
    "ds_a/partial/ds_a.parquet",  # no config.json: not archived yet
    "ds_b/26c/config.json",
    "stray.txt",
]


def _assert_all_versions(archived: dict):
    assert {k: sorted(v) for k, v in archived.items()} == {
        "ds_a": ["20260101", "20260201"],
        "ds_b": ["26c"],
    }


def test_list_archived_versions_local(
    connector: IngestDatastoreConnector, tmp_path: Path
):
    for key in ARCHIVE_KEYS:
        (tmp_path / key).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / key).write_text("{}")
    archived = connector.list_archived_versions()
    _assert_all_versions(archived)
    assert archived["ds_b"]["26c"] is not None


@pytest.mark.parametrize("root_folder", ["", "ingest/datasets"])
def test_list_archived_versions_s3(create_buckets, root_folder):
    from dcpy.utils import s3

    from .conftest import TEST_BUCKET

    prefix = f"{root_folder}/" if root_folder else ""
    for key in ARCHIVE_KEYS + ["elsewhere/ds_c/1/config.json"]:
        s3.client().put_object(Bucket=TEST_BUCKET, Key=prefix + key, Body=b"{}")
    if root_folder:
        # a sibling folder sharing the prefix's first characters isn't listed
        s3.client().put_object(
            Bucket=TEST_BUCKET, Key="ingest/datasets_old/ds_x/1/config.json", Body=b"{}"
        )
    connector = IngestDatastoreConnector(
        storage=PathedStorageConnector.from_storage_kwargs(
            conn_type="test_ingest_datastore.s3",
            storage_backend=StorageType.S3,
            s3_bucket=TEST_BUCKET,
            root_folder=root_folder,
            _validate_root_path=False,
        )
    )
    archived = (
        connector.list_archived_versions()
    )  # elsewhere/ds_c is a level too deep to count
    _assert_all_versions(archived)
    assert archived["ds_b"]["26c"] is not None
    assert sorted(connector.list_archived_versions("ds_a")["ds_a"]) == [
        "20260101",
        "20260201",
    ]


def test_list_archived_versions_of_one_key(
    connector: IngestDatastoreConnector, tmp_path: Path
):
    for key in ARCHIVE_KEYS:
        (tmp_path / key).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / key).write_text("{}")
    assert list(connector.list_archived_versions("ds_b")) == ["ds_b"]
    assert sorted(connector.list_archived_versions("ds_a")["ds_a"]) == [
        "20260101",
        "20260201",
    ]
    assert connector.list_archived_versions("missing") == {}

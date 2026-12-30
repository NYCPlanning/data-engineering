"""Ingest's output locations: pushed to an ingest datastore with their receipt, cached on this
machine, pulled from the cache or else the store."""

import json
import shutil
from pathlib import Path

import pytest
from pydantic import BaseModel

from dcpy.lifecycle.ingest import connectors, locations

STORE = "edm.recipes.datasets"


class Receipt(BaseModel):
    id: str
    version: str


def _root() -> Path:
    return Path(
        str(connectors.get_processed_datastore_connector().storage.storage.root_path)
    )


@pytest.fixture
def output(tmp_path) -> Path:
    folder = tmp_path / "out"
    folder.mkdir()
    (folder / "ds.parquet").write_text("data")
    (folder / locations.RECEIPT).write_text('{"id": "ds", "version": "v1"}')
    (folder / "ds.csv").write_text("not pushed")
    return folder


@pytest.fixture
def pushed(output) -> locations.ArchiveLocation:
    return locations.push(
        locations.archive(STORE, "ds", "v1"),
        output,
        "ds.parquet",
        Receipt(id="ds", version="v1"),
    )


def test_push_writes_the_file_and_its_receipt(pushed):
    assert sorted(p.name for p in (_root() / "ds" / "v1").iterdir()) == [
        locations.RECEIPT,
        "ds.parquet",
    ]
    assert json.loads((_root() / "ds" / "v1" / locations.RECEIPT).read_text()) == {
        "id": "ds",
        "version": "v1",
    }
    assert locations.exists(pushed)


def test_pull_after_push_reads_the_cache(pushed):
    shutil.rmtree(_root() / "ds")
    folder = locations.pull(pushed)
    assert folder == locations.cache_path(pushed)
    assert sorted(p.name for p in folder.iterdir()) == [
        locations.RECEIPT,
        "ds.parquet",
    ]


def test_pull_downloads_into_the_cache(pushed):
    shutil.rmtree(locations.cache_path(pushed).parent)
    folder = locations.pull(pushed)
    assert (folder / "ds.parquet").read_text() == "data"
    assert folder == locations.cache_path(pushed)


def test_pull_of_nothing_fails():
    with pytest.raises(FileNotFoundError, match="Nothing at"):
        locations.pull(locations.archive(STORE, "nope", "v1"))


def test_local_location_is_its_folder(output):
    location = locations.local(output, "ds", "v1")
    assert not location.archived
    assert locations.pull(location) == output
    with pytest.raises(ValueError, match="Nothing to push"):
        locations.push(location, output, "ds.parquet", Receipt(id="ds", version="v1"))


def test_empty_location_pulls_an_empty_folder():
    location = locations.empty("ds")
    assert not location.archived
    assert list(locations.pull(location).iterdir()) == []


def test_round_trips_as_json(pushed):
    dumped = json.loads(pushed.model_dump_json())
    assert locations.ArchiveLocation.model_validate(dumped) == pushed
    assert str(pushed) == f"{STORE}:ds/v1"

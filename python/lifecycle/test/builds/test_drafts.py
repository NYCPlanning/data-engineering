import pytest

from dcpy.lifecycle.builds.artifacts import drafts
from dcpy.lifecycle.stores.connectors import DraftsConnector
from dcpy.utils import s3

from ..conftest import PUBLISHING_BUCKET

PRODUCT = "db-pluto"


@pytest.fixture
def list_calls(create_buckets, monkeypatch):
    """Drafts of two versions in the bucket. Yields the S3 list requests made."""
    for draft in ["26v1/1-first", "26v1/2-second", "25v3.1/1-minor"]:
        s3.client().put_object(
            Bucket=PUBLISHING_BUCKET,
            Key=f"{PRODUCT}/draft/{draft}/qaqc/file.csv",
            Body=b"x",
        )
    connector = DraftsConnector.create()
    monkeypatch.setattr(drafts, "get_drafts_default_connector", lambda: connector)
    calls: list[str] = []
    connector.storage.storage.root_path.client.client.meta.events.register(
        "before-call.s3", lambda model, **_: calls.append(model.name)
    )
    return calls


def test_get_dataset_versions_takes_one_request(list_calls):
    assert drafts.get_dataset_versions(PRODUCT) == ["26v1", "25v3.1"]
    assert list_calls == ["ListObjectsV2"]


def test_get_dataset_version_revisions_takes_one_request(list_calls):
    assert drafts.get_dataset_version_revisions(PRODUCT, "26v1") == [
        "2-second",
        "1-first",
    ]
    assert list_calls == ["ListObjectsV2"]
    assert drafts.get_dataset_version_revisions(PRODUCT, "25v3.1") == ["1-minor"]


def test_missing_drafts_are_empty(list_calls):
    assert drafts.get_dataset_versions("db-nope") == []
    assert drafts.get_dataset_version_revisions(PRODUCT, "99v9") == []


def test_list_all_drafts(list_calls):
    assert drafts.list_all_drafts(PRODUCT) == [
        "26v1.2-second",
        "26v1.1-first",
        "25v3.1.1-minor",
    ]

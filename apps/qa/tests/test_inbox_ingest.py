from io import BytesIO

import pytest

from pages.inbox_ingest import helpers

RESOLVED = helpers.ResolvedInboxUpload(
    bucket="recipes",
    key="inbox/qa_app/inbox/ds/26a/ds.csv",
    processed_check_id="ds",
)


@pytest.fixture
def inbox(monkeypatch):
    """An in-memory inbox: keys of the objects in it, and what each upload wrote."""
    keys: set[str] = set()
    monkeypatch.setattr(helpers.s3, "object_exists", lambda bucket, key: key in keys)
    monkeypatch.setattr(
        helpers.s3,
        "folder_exists",
        lambda bucket, prefix: any(
            k.startswith(prefix.rstrip("/") + "/") for k in keys
        ),
    )
    monkeypatch.setattr(
        helpers.s3,
        "upload_file_obj",
        lambda file_obj, bucket, key: keys.add(key),
    )
    return keys


def test_upload_a_new_version(inbox):
    helpers.upload(RESOLVED, BytesIO(b"a"))  # type: ignore[arg-type]
    assert inbox == {RESOLVED.key}


@pytest.mark.parametrize(
    "existing",
    [RESOLVED.key, "inbox/qa_app/inbox/ds/26a/other_name.csv"],
)
def test_upload_refuses_a_version_already_in_the_inbox(inbox, existing):
    inbox.add(existing)
    with pytest.raises(helpers.VersionInInboxError, match="never replace"):
        helpers.upload(RESOLVED, BytesIO(b"b"))  # type: ignore[arg-type]
    assert inbox == {existing}


def test_another_version_doesnt_block(inbox):
    inbox.add("inbox/qa_app/inbox/ds/26/ds.csv")
    assert not helpers.is_in_inbox(RESOLVED)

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


@pytest.fixture
def inbox_connector():
    """The `inbox` connector as dcpy.gde registers it: the recipes bucket's inbox/."""
    from dcpy.connectors.s3 import S3Connector
    from dcpy.lifecycle import connector_registry

    connector_registry.connectors.register(
        S3Connector(conn_type="inbox", bucket="recipes", prefix="inbox/"),
        conn_type="inbox",
    )
    yield
    connector_registry.reload()


INBOX_TEMPLATE = """
id: bpl_libraries_inbox_test
attributes:
  name: BPL Libraries (Inbox Test)
ingestion:
  source:
    type: inbox
    key: qa_app/inbox/bpl_libraries_inbox_test/{{ version }}/bpl_libraries.csv
  file_format:
    type: csv
"""


@pytest.fixture
def templates(tmp_path, monkeypatch):
    """A templates directory with one inbox template."""
    from dcpy.lifecycle import ingest

    (tmp_path / "bpl_libraries_inbox_test.yml").write_text(INBOX_TEMPLATE)
    (tmp_path / "other.yml").write_text(
        INBOX_TEMPLATE.replace("qa_app/inbox/", "elsewhere/")
    )
    monkeypatch.setattr(ingest, "INGEST_DEF_DIR", tmp_path)
    return tmp_path


def test_inbox_templates_are_listed(templates):
    assert helpers.list_inbox_datasets() == ["bpl_libraries_inbox_test"]


def test_resolve_destination_goes_through_the_inbox_connector(
    templates, inbox_connector
):
    """The template names no bucket: its key resolves against the recipes bucket's inbox."""
    resolved = helpers.resolve_destination("bpl_libraries_inbox_test", "26a")
    assert resolved.bucket == "recipes"
    assert resolved.key == (
        "inbox/qa_app/inbox/bpl_libraries_inbox_test/26a/bpl_libraries.csv"
    )


def test_list_inbox_versions(inbox_connector, monkeypatch):
    seen = {}

    def subfolders(bucket, prefix):
        seen["at"] = (bucket, prefix)
        return ["26a", "26B"]

    monkeypatch.setattr(helpers.s3, "get_subfolders", subfolders)
    assert helpers.list_inbox_versions("ds") == ["26B", "26a"]
    assert seen["at"] == ("recipes", "inbox/qa_app/inbox/ds/")

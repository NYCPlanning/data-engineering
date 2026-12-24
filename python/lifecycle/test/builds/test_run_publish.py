"""run.publish: a draft to a published version through the registered drafts and published
connectors, so DCPY_DRAFTS_CONNECTOR / DCPY_PUBLISHED_CONNECTOR decide where it goes."""

import json
from datetime import datetime
from pathlib import Path
from unittest.mock import patch

import pytest

from dcpy.lifecycle import approvals, connector_registry
from dcpy.lifecycle.builds import run
from dcpy.lifecycle.stores import connectors
from dcpy.lifecycle.stores.models import PublishKey
from dcpy.utils import s3

from ..conftest import PUBLISHING_BUCKET

PRODUCT = "test-product"
VERSION = "24v2"
BUCKET = "other-publishing"  # not PUBLISHING_BUCKET
DRAFTS = "test.custom.drafts"
PUBLISHED = "test.custom.published"
APPROVALS = "test.run_publish.approvals"


class _Approvals(approvals.ApprovalSource):
    given: list[approvals.Approval] = []

    def approvals(self, product=None):
        return [a for a in self.given if product in (None, a.product)]


@pytest.fixture
def stores(create_buckets, monkeypatch):
    """Drafts and published connectors under non-default names, in their own bucket, chosen
    by env var."""
    s3.client().create_bucket(Bucket=BUCKET)
    drafts = connectors.create_drafts_connector(conn_type=DRAFTS, s3_bucket=BUCKET)
    published = connectors.create_published_connector(
        conn_type=PUBLISHED, s3_bucket=BUCKET
    )
    connector_registry.connectors.register(drafts, conn_type=DRAFTS)
    connector_registry.connectors.register(published, conn_type=PUBLISHED)
    monkeypatch.setenv("DCPY_DRAFTS_CONNECTOR", DRAFTS)
    monkeypatch.setenv("DCPY_PUBLISHED_CONNECTOR", PUBLISHED)
    monkeypatch.setenv("DCPY_APPROVALS_CONNECTOR", "nothing.registered")
    return drafts, published


def _draft(
    drafts, tmp_path: Path, revision: str, build_id: str = f"20261201T1200-{VERSION}"
) -> None:
    src = tmp_path / revision
    (src / "build").mkdir(parents=True)
    (src / "build" / "data.csv").write_text("a\n1\n")
    (src / "build" / "build_metadata.json").write_text(
        json.dumps(
            {
                "timestamp": "2026-12-01T12:00:00",
                "version": VERSION,
                "draft_revision_name": revision,
                "build_id": build_id,
                "recipe": {"name": "t", "product": PRODUCT, "inputs": {}},
            }
        )
    )
    drafts.push_versioned(PRODUCT, f"{VERSION}.{revision}", source_path=src)


def _keys(bucket: str) -> list[str]:
    listed = s3.client().list_objects_v2(Bucket=bucket).get("Contents", [])
    return sorted(o["Key"] for o in listed)


def _metadata(published, version: str) -> dict:
    key = f"{published.version_path(PRODUCT, version)}/build/build_metadata.json"
    body = s3.client().get_object(Bucket=BUCKET, Key=key)["Body"].read()
    return json.loads(body)


def test_publishes_through_the_registered_connector(stores, tmp_path):
    drafts, published = stores
    _draft(drafts, tmp_path, "1-first")
    _draft(drafts, tmp_path, "2-fixes-bad-bbls")

    key = run.publish(PRODUCT, VERSION)  # the latest revision
    assert key == PublishKey(PRODUCT, VERSION)
    assert published.list_versions(PRODUCT) == [VERSION]
    md = _metadata(published, VERSION)
    assert md["version"] == VERSION
    # what promote recorded carries over
    assert md["draft_revision_name"] == "2-fixes-bad-bbls"
    assert md["build_id"] == f"20261201T1200-{VERSION}"
    assert "approval" not in md  # none found
    # in the connector's bucket, nothing in the default one
    assert f"{published.version_path(PRODUCT, VERSION)}/build/data.csv" in _keys(BUCKET)
    assert not [k for k in _keys(PUBLISHING_BUCKET) if k.startswith(PRODUCT)]


def test_publishes_the_revision_asked_for(stores, tmp_path):
    drafts, published = stores
    _draft(drafts, tmp_path, "1-first")
    _draft(drafts, tmp_path, "2-second")
    run.publish(PRODUCT, VERSION, draft_revision_num=1)
    assert _metadata(published, VERSION)["draft_revision_name"] == "1-first"


def test_published_versions_are_immutable_and_patches_are_new(stores, tmp_path):
    drafts, published = stores
    _draft(drafts, tmp_path, "1-first")
    run.publish(PRODUCT, VERSION)
    with pytest.raises(ValueError, match="already exists"):
        run.publish(PRODUCT, VERSION)

    key = run.publish(PRODUCT, VERSION, is_patch=True)
    assert key == PublishKey(PRODUCT, "24v2.0.1")
    assert set(published.list_versions(PRODUCT)) == {VERSION, "24v2.0.1"}
    assert _metadata(published, "24v2.0.1")["version"] == "24v2.0.1"
    assert _metadata(published, VERSION)["version"] == VERSION


def test_records_the_drafts_approval(stores, tmp_path, monkeypatch):
    drafts, published = stores
    _draft(drafts, tmp_path, "1-first")
    approval = approvals.Approval(
        product=PRODUCT,
        version=VERSION,
        revision="1-first",
        approver="gis",
        time=datetime(2026, 12, 7, 12),
        link="https://example.com/issues/1",
    )
    connector_registry.connectors.register(
        _Approvals(conn_type=APPROVALS, given=[approval]), conn_type=APPROVALS
    )
    monkeypatch.setenv("DCPY_APPROVALS_CONNECTOR", APPROVALS)
    run.publish(PRODUCT, VERSION)
    md = _metadata(published, VERSION)
    assert approvals.Approval.model_validate(md["approval"]) == approval


def test_no_drafts(stores):
    with pytest.raises(FileNotFoundError, match="no drafts of 24v2"):
        run.publish(PRODUCT, VERSION)


def test_downloads_the_metadata_when_asked(stores, tmp_path):
    drafts, _ = stores
    _draft(drafts, tmp_path, "1-first")
    out = tmp_path / "md"
    out.mkdir()
    run.publish(PRODUCT, VERSION, metadata_file_dir=out)
    found = list(out.rglob("build_metadata.json"))
    assert found and json.loads(found[0].read_text())["version"] == VERSION


def test_the_old_cli_is_a_shim(stores, tmp_path, monkeypatch):
    from typer.testing import CliRunner

    from dcpy.lifecycle.stores import publishing

    drafts, published = stores
    _draft(drafts, tmp_path, "1-first")
    monkeypatch.chdir(tmp_path)
    with patch.object(run, "publish", wraps=run.publish) as wrapped:
        result = CliRunner().invoke(
            publishing.app,
            ["publish", "-p", PRODUCT, "-v", VERSION, "--download-metadata"],
            catch_exceptions=False,
        )
    assert result.exit_code == 0, result.output
    wrapped.assert_called_once()
    assert published.list_versions(PRODUCT) == [VERSION]
    assert list(tmp_path.rglob("build_metadata.json"))


def test_emits_version_published_on_success_only(stores, tmp_path, monkeypatch):
    from dcpy.lifecycle import events

    seen: list = []
    monkeypatch.setattr(events, "_handlers", [("test", seen.append)])
    drafts, _ = stores
    _draft(drafts, tmp_path, "1-first")

    run.publish(PRODUCT, VERSION)
    with pytest.raises(ValueError, match="already exists"):
        run.publish(PRODUCT, VERSION)
    run.publish(PRODUCT, VERSION, is_patch=True)

    assert seen == [
        events.VersionPublished(store=PUBLISHED, product=PRODUCT, version=VERSION),
        events.VersionPublished(store=PUBLISHED, product=PRODUCT, version="24v2.0.1"),
    ]


def test_an_approved_newer_draft_publishes_as_a_patch(stores, tmp_path, monkeypatch):
    """What the approvals sensor does: ask to_publish, then publish."""
    drafts, published = stores
    _draft(drafts, tmp_path, "1-first", build_id=f"20261201T1200-{VERSION}")
    _draft(drafts, tmp_path, "2-fixes", build_id=f"20261202T1200-{VERSION}")
    second = approvals.Approval(
        product=PRODUCT,
        version=VERSION,
        revision="2-fixes",
        approver="gis",
        time=datetime(2026, 12, 8, 12),
    )
    connector_registry.connectors.register(
        _Approvals(conn_type=APPROVALS, given=[second]), conn_type=APPROVALS
    )
    monkeypatch.setenv("DCPY_APPROVALS_CONNECTOR", APPROVALS)
    run.publish(PRODUCT, VERSION, draft_revision_num=1)

    def target(approval):
        return approvals.to_publish(
            approval,
            published.list_versions(PRODUCT),
            published_from=lambda v: approvals.published_from(PRODUCT, v),
            draft_build_id=lambda: approvals.draft_build_id(
                PRODUCT, approval.version, approval.revision
            ),
        )

    patch = target(second)
    assert (patch.version, patch.is_patch) == ("24v2.0.1", True)
    key = run.publish(
        PRODUCT, VERSION, draft_revision_num=second.revision_num, is_patch=True
    )
    assert key == PublishKey(PRODUCT, "24v2.0.1")
    # the patch records the draft revision and build it came from, and the approval
    md = _metadata(published, "24v2.0.1")
    assert md["version"] == "24v2.0.1"
    assert md["draft_revision_name"] == "2-fixes"
    assert md["build_id"] == f"20261202T1200-{VERSION}"
    assert approvals.Approval.model_validate(md["approval"]) == second
    # approved again (or seen again): nothing to publish
    assert target(second).version is None
    assert target(second.model_copy(update={"revision": "1-first"})).version is None

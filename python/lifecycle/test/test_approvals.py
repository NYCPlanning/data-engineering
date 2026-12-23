"""dcpy.lifecycle.approvals: the ApprovalSource connector, its lookup and CLI."""

from datetime import datetime

import pytest
from typer.testing import CliRunner

from dcpy.lifecycle import approvals, connector_registry

T0 = datetime(2026, 12, 7, 12)
T1 = datetime(2026, 12, 7, 13)


class _Source(approvals.ApprovalSource):
    given: list[approvals.Approval] = []

    def approvals(self, product=None):
        return [a for a in self.given if product in (None, a.product)]

    def approve(self, product, version, revision, approver):
        approval = approvals.Approval(
            product=product,
            version=version,
            revision=revision,
            approver=approver,
            time=T1,
        )
        self.given.append(approval)
        return approval


def _approval(**kwargs) -> approvals.Approval:
    return approvals.Approval(
        **{
            "product": "pluto",
            "version": "26v1",
            "revision": "2-fixes",
            "approver": "gis",
            "time": T0,
            **kwargs,
        }
    )


@pytest.fixture
def source(monkeypatch) -> _Source:
    s = _Source(conn_type="test.approvals", given=[])
    connector_registry.connectors.register(s, conn_type="test.approvals")  # type: ignore[arg-type]
    monkeypatch.setenv("DCPY_APPROVALS_CONNECTOR", "test.approvals")
    return s


def test_approval_names_a_draft():
    a = _approval()
    assert a.revision_num == 2
    assert a.draft == "26v1/2-fixes"


def test_source_name_defaults_to_approvals(monkeypatch):
    monkeypatch.delenv("DCPY_APPROVALS_CONNECTOR", raising=False)
    assert approvals.source_name() == "approvals"


def test_approval_for_finds_the_earliest(source: _Source):
    later = _approval(approver="other", time=T1)
    source.given += [later, _approval(), _approval(revision="1")]
    assert approvals.approval_for("pluto", "26v1", "2-fixes") == _approval()
    assert approvals.approval_for("pluto", "26v1", "3") is None


def test_source_must_be_an_approval_source(monkeypatch):
    from dcpy.connectors.web import WebConnector

    connector_registry.connectors.register(
        WebConnector(conn_type="test.not_approvals"), conn_type="test.not_approvals"
    )
    monkeypatch.setenv("DCPY_APPROVALS_CONNECTOR", "test.not_approvals")
    with pytest.raises(TypeError, match="not an ApprovalSource"):
        approvals.source()


def test_cli_approve_then_list(source: _Source):
    runner = CliRunner()
    result = runner.invoke(
        approvals.app, ["approve", "template", "24Q3", "1", "--approver", "me"]
    )
    assert result.exit_code == 0, result.output
    listed = runner.invoke(approvals.app, ["list", "template"])
    assert listed.exit_code == 0, listed.output
    assert approvals.Approval.model_validate_json(listed.output.strip()) == (
        approvals.Approval(
            product="template", version="24Q3", revision="1", approver="me", time=T1
        )
    )


def test_approve_isnt_supported_everywhere():
    class _ReadOnly(approvals.ApprovalSource):
        def approvals(self, product=None):
            return []

    with pytest.raises(NotImplementedError):
        _ReadOnly(conn_type="x").approve("p", "v", "1", "me")


def test_review_requests_are_optional():
    class _ReadOnly(approvals.ApprovalSource):
        def approvals(self, product=None):
            return []

    source = _ReadOnly(conn_type="x")
    source.check_review_requests()  # nothing to check
    request = approvals.ReviewRequest(
        product="p", version="v", revision="1", location="bucket/p/v/draft/1/"
    )
    assert source.request_review(request) is None


def test_request_review_goes_to_the_source(source: _Source, monkeypatch):
    seen: list[approvals.ReviewRequest] = []

    def request_review(self, r):
        seen.append(r)
        return "link"

    monkeypatch.setattr(_Source, "request_review", request_review)
    request = approvals.ReviewRequest(
        product="pluto", version="26v1", revision="2-fixes", location="x/"
    )
    assert approvals.request_review(request) == "link"
    assert seen == [request]
    assert request.draft == "26v1/2-fixes"


# to_publish: what an approved draft publishes as

V = "26v2.1"


def _published(records: dict[str, tuple[str | None, str | None]]):
    """{version: (draft revision, build id)} -> a published_from that records what it read."""
    read: list[str] = []

    def published_from(version: str) -> approvals.PublishedFrom:
        read.append(version)
        revision, build_id = records[version]
        return approvals.PublishedFrom(version, revision, build_id)

    published_from.read = read  # type: ignore[attr-defined]
    return published_from


def _to_publish(revision: str, records: dict, build_id: str | None = "b-new"):
    def draft_build_id():
        return build_id

    return approvals.to_publish(
        _approval(version=V, revision=revision),
        ["26v1", "26v2", *records],
        published_from=_published(records),
        draft_build_id=draft_build_id,
    )


def test_unpublished_version_publishes_as_itself():
    def no_reads(_):
        raise AssertionError("nothing to read")

    target = approvals.to_publish(
        _approval(version=V, revision="1"),
        ["26v1", "26v2"],
        published_from=no_reads,
        draft_build_id=no_reads,  # type: ignore[arg-type]
    )
    assert (target.version, target.is_patch) == (V, False)


def test_newer_revision_publishes_the_next_patch():
    target = _to_publish("2-fixes", {V: ("1", "b-1")})
    assert (target.version, target.is_patch) == ("26v2.1.1", True)
    assert "newer than draft 1" in target.reason


def test_patch_of_a_patch():
    target = _to_publish("3", {V: ("1", "b-1"), "26v2.1.1": ("2-fixes", "b-2")})
    assert (target.version, target.is_patch) == ("26v2.1.2", True)


def test_same_revision_is_skipped():
    target = _to_publish("1", {V: ("1", "b-1")})
    assert target.version is None
    assert "published as 26v2.1" in target.reason


def test_same_revision_published_as_a_patch_is_skipped():
    target = _to_publish("2-fixes", {V: ("1", "b-1"), "26v2.1.1": ("2-fixes", "b-2")})
    assert target.version is None
    assert "published as 26v2.1.1" in target.reason


def test_older_revision_is_skipped():
    target = _to_publish("2", {V: ("1", "b-1"), "26v2.1.1": ("3", "b-3")})
    assert target.version is None
    assert "older than draft 3" in target.reason


def test_a_revision_of_a_published_build_is_skipped():
    target = _to_publish("2", {V: ("1", "b-1")}, build_id="b-1")
    assert target.version is None
    assert "build b-1" in target.reason


def test_unrecorded_revisions_are_skipped():
    target = _to_publish("2", {V: (None, None)})
    assert target.version is None
    assert "by hand" in target.reason


def test_reads_only_the_versions_release():
    published_from = _published({V: ("1", "b-1"), "26v2.1.1": ("2", "b-2")})
    approvals.to_publish(
        _approval(version=V, revision="3"),
        ["26v2", V, "26v2.1.1", "26v2.2", "not-a-version"],
        published_from=published_from,
        draft_build_id=lambda: None,
    )
    assert published_from.read == [V, "26v2.1.1"]  # type: ignore[attr-defined]

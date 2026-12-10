"""run.request_review: a promoted draft's review, asked of the approvals source."""

import pytest

import dcpy.configuration
from dcpy.lifecycle import approvals, connector_registry
from dcpy.lifecycle.builds import run
from dcpy.lifecycle.stores.models import DraftKey

APPROVALS = "test.run_request_review.approvals"


class _Approvals(approvals.ApprovalSource):
    requested: list[approvals.ReviewRequest] = []

    def approvals(self, product=None):
        return []

    def request_review(self, request):
        self.requested.append(request)
        return "https://example.com/review"


@pytest.fixture
def source(monkeypatch) -> _Approvals:
    s = _Approvals(conn_type=APPROVALS, requested=[])
    connector_registry.connectors.register(s, conn_type=APPROVALS)  # type: ignore[arg-type]
    monkeypatch.setenv("DCPY_APPROVALS_CONNECTOR", APPROVALS)
    return s


def test_requests_the_drafts_review_with_its_location(source, monkeypatch):
    monkeypatch.setattr(dcpy.configuration, "PUBLISHING_BUCKET", "edm-publishing")
    draft = DraftKey("pluto", "26v4", "2-fixes")
    where = run.request_review(draft, build_id="20261205T1432-26v4", link="run-link")
    assert where == "https://example.com/review"
    assert source.requested == [
        approvals.ReviewRequest(
            product="pluto",
            version="26v4",
            revision="2-fixes",
            location=f"edm-publishing/{draft.path}/",
            build_id="20261205T1432-26v4",
            link="run-link",
        )
    ]
    assert "26v4" in draft.path and "2-fixes" in draft.path


def test_location_without_a_bucket_is_the_drafts_path(source, monkeypatch):
    monkeypatch.setattr(dcpy.configuration, "PUBLISHING_BUCKET", None)
    draft = DraftKey("pluto", "26v4", "1")
    run.request_review(draft)
    assert source.requested[0].location == f"{draft.path}/"

"""The promote job: a PromoteRequest's request_review reaches promote, the review is requested
in its own op after the draft is reported, and a request that can't be made fails the run."""

import pytest
from builds.jobs import promote_job, run_config
from dagster import DagsterInstance

from dcpy.lifecycle import approvals
from dcpy.lifecycle.builds import run
from dcpy.lifecycle.launch import PromoteRequest, validate
from dcpy.lifecycle.stores.models import DraftKey

DRAFT = DraftKey("template", "24Q3", "1-fixes")
BUILD_ID = "20261205T1432-24Q3"


@pytest.fixture
def calls(monkeypatch):
    seen: list = []
    monkeypatch.setattr(
        approvals, "check_review_requests", lambda: seen.append(("check",))
    )

    def promote(product, build_id, summary=""):
        seen.append(("promote", product, build_id, summary))
        return DRAFT

    def request_review(draft, build_id=None, link=None):
        seen.append(("request_review", draft, build_id, link))
        return "https://example.com/issue"

    monkeypatch.setattr(run, "promote", promote)
    monkeypatch.setattr(run, "request_review", request_review)
    monkeypatch.setenv("DAGSTER_PUBLIC_URL", "https://dagster.example/")
    return seen


def _execute(request: dict):
    model = validate("promote", request)
    return promote_job.execute_in_process(
        run_config=run_config("promote", model),
        instance=DagsterInstance.ephemeral(),
        raise_on_error=False,
    )


def test_review_is_requested_by_default(calls):
    result = _execute({"product": "template", "build_id": BUILD_ID, "summary": "fixes"})
    assert result.success
    assert calls[0] == ("check",)  # before anything is promoted
    assert calls[1] == ("promote", "template", BUILD_ID, "fixes")
    assert calls[2] == (
        "request_review",
        DRAFT,
        BUILD_ID,
        f"https://dagster.example/runs/{result.run_id}",
    )


def test_review_can_be_skipped(calls):
    result = _execute(
        {"product": "template", "build_id": BUILD_ID, "request_review": False}
    )
    assert result.success
    assert [c[0] for c in calls] == ["promote"]


def test_a_source_that_cant_take_requests_fails_before_promoting(calls, monkeypatch):
    def missing():
        raise RuntimeError("GHP_TOKEN isn't set")

    monkeypatch.setattr(approvals, "check_review_requests", missing)
    result = _execute({"product": "template", "build_id": BUILD_ID})
    assert not result.success
    assert calls == []  # nothing promoted


def test_a_failed_request_fails_the_run_after_promoting(calls, monkeypatch):
    def refused(draft, build_id=None, link=None):
        raise RuntimeError("Dispatching create_qa_issue.yml failed (403)")

    monkeypatch.setattr(run, "request_review", refused)
    result = _execute({"product": "template", "build_id": BUILD_ID})
    assert not result.success
    assert result.output_for_node("promote_build")["revision"] == "1-fixes"
    [failure] = [e for e in result.all_events if e.event_type_value == "STEP_FAILURE"]
    assert failure.step_key == "request_review"
    message = failure.event_specific_data.error.message
    assert (
        "template 24Q3/1-fixes was promoted, but its review wasn't requested" in message
    )
    assert "403" in message


def test_request_carries_the_option():
    assert PromoteRequest(product="p", build_id="b").request_review is True

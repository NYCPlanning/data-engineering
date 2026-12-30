"""approved_drafts: each approved draft launches publish at most once, as its version, as the
version's next patch when it's newer than what that was published from, or not at all."""

from datetime import datetime

import pytest
from builds import assets
from builds.jobs import publish_job, run_config
from builds.sensors import make_approvals_sensor, publish_run_key
from dagster import (
    AssetMaterialization,
    DagsterInstance,
    DagsterRun,
    DagsterRunStatus,
    SkipReason,
    build_sensor_context,
)

from dcpy.lifecycle import approvals
from dcpy.lifecycle.launch import PublishRequest

PRODUCT = "template"
VERSION = "24Q3"


def _approval(revision: str, hour: int = 12, product: str = PRODUCT, version=VERSION):
    return approvals.Approval(
        product=product,
        version=version,
        revision=revision,
        approver="gis",
        time=datetime(2026, 12, 8, hour),
        link=f"https://example.com/{revision}",
    )


class _Source:
    def __init__(self, given):
        self.given = given

    def approvals(self, product=None):
        return list(self.given)


@pytest.fixture
def given(monkeypatch):
    """Approvals, what each published version came from {version: (revision, build id)}, and
    each draft's build id {revision: build id}: the store, faked."""
    state = {"approvals": [], "published_from": {}, "builds": {}, "read": []}
    monkeypatch.setattr(approvals, "source", lambda: _Source(state["approvals"]))

    def published_from(product, version):
        state["read"].append(version)
        revision, build_id = state["published_from"][version]
        return approvals.PublishedFrom(version, revision, build_id)

    monkeypatch.setattr(approvals, "published_from", published_from)
    monkeypatch.setattr(
        approvals,
        "draft_build_id",
        lambda product, version, revision: state["builds"].get(revision),
    )
    return state


def _publish(instance, version: str):
    """`version` published: a partition of template/published."""
    instance.add_dynamic_partitions(
        assets.partitions_def_name(PRODUCT, assets.PUBLISHED), [version]
    )
    instance.report_runless_asset_event(
        AssetMaterialization(
            asset_key=assets.asset_key(PRODUCT, assets.PUBLISHED), partition=version
        )
    )


def _run(instance, request: PublishRequest, status, run_key: str | None = None):
    tags = {"dagster/run_key": run_key} if run_key else {}
    instance.add_run(
        DagsterRun(
            job_name=publish_job.name,
            run_config=run_config("publish", request),
            tags=tags,
            status=status,
        )
    )


def _tick(instance):
    sensor = make_approvals_sensor([PRODUCT])
    return sensor(build_sensor_context(instance=instance))


def _request(run_request) -> PublishRequest:
    config = run_request.run_config["ops"]["publish_draft"]["config"]["request"]
    return PublishRequest.model_validate(config)


def test_unpublished_version_publishes_as_itself(given):
    instance = DagsterInstance.ephemeral()
    given["approvals"] = [_approval("1"), _approval("1", product="not_ours")]
    [run_request] = _tick(instance)
    assert run_request.run_key == publish_run_key(PRODUCT, VERSION, "1")
    assert _request(run_request) == PublishRequest(
        product=PRODUCT, version=VERSION, draft_revision_num=1, is_patch=False
    )
    assert run_request.tags == {
        "product": PRODUCT,
        "version": VERSION,
        "publish_as": VERSION,
        "approver": "gis",
        "approval_link": "https://example.com/1",
    }
    assert given["read"] == []  # nothing published: nothing read


def test_newer_draft_of_a_published_version_publishes_a_patch(given):
    instance = DagsterInstance.ephemeral()
    _publish(instance, VERSION)
    given["published_from"] = {VERSION: ("1", "b-1")}
    given["builds"] = {"2-fixes": "b-2"}
    given["approvals"] = [_approval("1"), _approval("2-fixes", hour=13)]
    [run_request] = _tick(instance)
    assert run_request.run_key == publish_run_key(PRODUCT, VERSION, "2-fixes")
    assert _request(run_request) == PublishRequest(
        product=PRODUCT, version=VERSION, draft_revision_num=2, is_patch=True
    )
    assert run_request.tags["publish_as"] == "24Q3.1"


def test_patch_of_a_patch(given):
    instance = DagsterInstance.ephemeral()
    _publish(instance, VERSION)
    _publish(instance, "24Q3.1")
    given["published_from"] = {VERSION: ("1", "b-1"), "24Q3.1": ("2", "b-2")}
    given["approvals"] = [_approval("3")]
    [run_request] = _tick(instance)
    assert _request(run_request).is_patch
    assert run_request.tags["publish_as"] == "24Q3.2"


def test_published_or_older_drafts_are_skipped(given):
    instance = DagsterInstance.ephemeral()
    _publish(instance, VERSION)
    _publish(instance, "24Q3.1")
    given["published_from"] = {VERSION: ("1", "b-1"), "24Q3.1": ("3", "b-3")}
    given["builds"] = {"4": "b-3"}  # promoted from a build already published
    given["approvals"] = [
        _approval("1"),
        _approval("2"),
        _approval("3"),
        _approval("4"),
    ]
    assert isinstance(_tick(instance), SkipReason)
    # published versions are read once per process
    sensor = make_approvals_sensor([PRODUCT])
    sensor(build_sensor_context(instance=instance))
    given["read"].clear()
    sensor(build_sensor_context(instance=instance))
    assert given["read"] == []


def test_launched_approvals_arent_decided_again(given):
    instance = DagsterInstance.ephemeral()
    _publish(instance, VERSION)
    request = PublishRequest(product=PRODUCT, version=VERSION, draft_revision_num=2)
    _run(
        instance,
        request,
        DagsterRunStatus.FAILURE,
        run_key=publish_run_key(PRODUCT, VERSION, "2"),
    )
    given["approvals"] = [_approval("2")]
    assert isinstance(_tick(instance), SkipReason)
    assert given["read"] == []


def test_a_version_publishing_waits(given):
    instance = DagsterInstance.ephemeral()
    # by hand, without a run key
    _run(
        instance,
        PublishRequest(product=PRODUCT, version=VERSION),
        DagsterRunStatus.STARTED,
    )
    given["approvals"] = [_approval("1")]
    assert isinstance(_tick(instance), SkipReason)


def test_one_launch_per_version_per_tick(given):
    instance = DagsterInstance.ephemeral()
    given["approvals"] = [
        _approval("2", hour=13),
        _approval("1", hour=12),
        _approval("1", version="24Q4"),
    ]
    run_requests = _tick(instance)
    # the earliest approval of 24Q3; 2 waits for its publish to decide
    assert [r.run_key for r in run_requests] == [
        publish_run_key(PRODUCT, VERSION, "1"),
        publish_run_key(PRODUCT, "24Q4", "1"),
    ]


def test_an_approval_that_cant_be_decided_doesnt_stop_the_others(given):
    instance = DagsterInstance.ephemeral()
    _publish(instance, VERSION)
    given["published_from"] = {}  # unreadable: KeyError
    given["approvals"] = [_approval("2"), _approval("1", version="24Q4")]
    [run_request] = _tick(instance)
    assert run_request.run_key == publish_run_key(PRODUCT, "24Q4", "1")

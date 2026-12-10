"""app_db_schemas_pending: which sets it launches app_db_schemas for, and when it holds off."""

from pathlib import Path

import app_schemas
import pytest
from dagster import DagsterInstance, DagsterRunStatus

from dcpy.services import migrations

SET = migrations.MigrationSet("demo", "demo", Path("."), "DEMO_PG_URL")


@pytest.fixture
def at(monkeypatch):
    """The demo set's database revision (head is 0002); set state["at"]."""
    state: dict = {"at": "0001"}
    monkeypatch.setenv("DEMO_PG_URL", "postgresql://u@h/db")
    monkeypatch.setattr(migrations, "head", lambda ms: "0002")

    def current(ms):
        if isinstance(state["at"], Exception):
            raise state["at"]
        return state["at"]

    monkeypatch.setattr(migrations, "current", current)
    return state


def _pending(instance):
    return app_schemas.pending(instance, {"demo": SET})


def _add_run(instance, status, tags):
    run = instance.create_run_for_job(
        app_schemas.downgrade_app_schema,
        run_config={
            "ops": {"downgrade_schema": {"config": {"set": "x", "revision": "y"}}}
        },
        tags=tags,
    )
    instance.report_run_failed(run) if status == DagsterRunStatus.FAILURE else None
    return run


def test_requests_a_set_behind_its_head(at):
    with DagsterInstance.ephemeral() as instance:
        requests, reasons = _pending(instance)
    assert [(r.partition_key, r.tags) for r in requests] == [
        (
            "demo",
            {
                app_schemas.SET_TAG: "demo",
                app_schemas.FROM_TAG: "0001",
                app_schemas.TO_TAG: "0002",
            },
        )
    ]
    assert reasons == []


def test_never_migrated_is_base(at):
    at["at"] = None
    with DagsterInstance.ephemeral() as instance:
        (request,), _ = _pending(instance)
    assert request.tags[app_schemas.FROM_TAG] == "base"


def test_at_head_or_unreachable_or_unset_requests_nothing(at, monkeypatch):
    with DagsterInstance.ephemeral() as instance:
        at["at"] = "0002"
        assert _pending(instance) == ([], [])
        at["at"] = ConnectionError("no route")
        requests, reasons = _pending(instance)
        assert requests == [] and "can't read its revision" in reasons[0]
        monkeypatch.delenv("DEMO_PG_URL")
        assert _pending(instance) == ([], ["demo: DEMO_PG_URL not set"])


def test_holds_off_after_a_failed_upgrade_to_the_same_head(at):
    tags = {
        app_schemas.SET_TAG: "demo",
        app_schemas.FROM_TAG: "0001",
        app_schemas.TO_TAG: "0002",
    }
    with DagsterInstance.ephemeral() as instance:
        _add_run(instance, DagsterRunStatus.FAILURE, tags)
        requests, reasons = _pending(instance)
        assert requests == [] and "failed in run" in reasons[0]
        # A different starting point (e.g. after a downgrade) is tried again.
        at["at"] = None
        requests, _ = _pending(instance)
        assert [r.partition_key for r in requests] == ["demo"]


def test_holds_off_while_a_run_is_going(at):
    with DagsterInstance.ephemeral() as instance:
        _add_run(instance, DagsterRunStatus.NOT_STARTED, {app_schemas.SET_TAG: "demo"})
        requests, reasons = _pending(instance)
    assert requests == [] and "still going" in reasons[0]


def test_downgrade_is_on_no_schedule_or_sensor():
    from definitions import defs

    targets = [s.job_name for s in defs.schedules or []] + [
        t.job_name for s in defs.sensors or [] for t in s.targets
    ]
    assert "downgrade_app_schema" not in targets
    # Loads as the code server does: op and job names can't clash.
    defs.get_repository_def().load_all_definitions()
    assert defs.resolve_job_def("downgrade_app_schema")


def test_downgrade_job(monkeypatch):
    calls = []
    state = {"at": "0002"}

    def downgrade(ms, to):
        calls.append((ms.name, to))
        state["at"] = None if to == "base" else to

    monkeypatch.setattr(migrations, "get", lambda name: SET)
    monkeypatch.setattr(migrations, "current", lambda ms: state["at"])
    monkeypatch.setattr(migrations, "downgrade", downgrade)
    result = app_schemas.downgrade_app_schema.execute_in_process(
        run_config={
            "ops": {"downgrade_schema": {"config": {"set": "demo", "revision": "0001"}}}
        }
    )
    assert result.success
    assert calls == [("demo", "0001")]

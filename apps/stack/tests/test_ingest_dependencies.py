"""Ingest dependencies, per apps/dagster/SPEC.md: when a parent template archives version v, its
child is ingested at v, once, by the child's automation sensor.

Parent: bpl_libraries_inbox_test, its source files in the seed (see test_ingest.py). Child:
bpl_libraries_inbox_test_child, whose source is the parent's archive at the child's version."""

import json
import time

import pytest
from conftest import RUNNER, Stack

PARENT = "bpl_libraries_inbox_test"
CHILD = "bpl_libraries_inbox_test_child"
V1 = "20261201"
BUCKET = "edm-recipes"
# The family's partitions: the child shares its parent's.
PARTITIONS_DEF = f"ingest__{PARENT}"
# Seconds to wait for the child's run: a few sensor ticks (5s in the stack) and an ingest.
CHILD_TIMEOUT = 240
# Ticks to wait for a second run that shouldn't come.
SETTLE_SECONDS = 30
SENSOR = f"ingest_after_parents__{CHILD}"


def _datasets_prefix(dataset: str) -> str:
    return f"ingest/datasets/{dataset}/"


def _raw_prefix(template: str) -> str:
    return f"ingest/raw/{template}/"


def _ingest_parent(stack: Stack, version: str) -> None:
    request = {"template": PARENT, "version": version, "push": True}
    config = {"ops": {"run_ingest": {"config": {"request": request}}}}
    path = f"/tmp/ingest_deps_{version}.json"
    stack.exec(RUNNER, "sh", "-c", f"cat > {path}", input=json.dumps(config))
    stack.dagster(
        "job", "execute", "-m", "definitions", "-a", "defs", "-j", "ingest",
        "--config", path,
    )  # fmt: skip


def _child_runs(stack: Stack, after: int = 0) -> list[tuple[str, str]]:
    """(partition, status) of the runs tagged with the child template since run id `after`,
    oldest first."""
    rows = stack.sql(
        "dagster",
        "select coalesce(p.value, ''), r.status from runs r "
        "join run_tags t on t.run_id = r.run_id and t.key = 'template' "
        f"and t.value = '{CHILD}' "
        "left join run_tags p on p.run_id = r.run_id and p.key = 'dagster/partition' "
        f"where r.id > {after} order by r.id",
    )
    return [(r[0], r[1]) for r in rows]


def _child_materializations(stack: Stack, after: int) -> list[tuple[str, str]]:
    """(partition, run id or 'runless') of the child asset's materializations since event id
    `after`. A wipe keeps the events, only marking the asset wiped."""
    asset_key = json.dumps(["ingest", CHILD])
    rows = stack.sql(
        "dagster",
        "select partition, coalesce(nullif(run_id, ''), 'runless') from event_logs "
        "where dagster_event_type = 'ASSET_MATERIALIZATION' "
        f"and asset_key = '{asset_key}' and id > {after} order by id",
    )
    return [(r[0], r[1]) for r in rows]


def _sensor(stack: Stack, action: str) -> None:
    stack.dagster("sensor", action, "-m", "definitions", "-a", "defs", SENSOR)


def _wait_for_child_runs_to_finish(stack: Stack) -> None:
    """Child runs launched earlier (test_ingest archives the parent) mustn't write while this
    test runs. With the sensor stopped, wait out the ones in flight."""
    deadline = time.time() + CHILD_TIMEOUT
    time.sleep(10)  # a tick already under way submits its runs
    while time.time() < deadline:
        if not any(
            s in ("QUEUED", "NOT_STARTED", "STARTING", "STARTED")
            for _, s in _child_runs(stack)
        ):
            return
        time.sleep(2)
    raise AssertionError(f"{CHILD} runs still in flight: {_child_runs(stack)}")


@pytest.fixture
def cleared(stack: Stack):
    """Nothing archived, catalogued or reported for the parent or the child, no child runs in
    flight. Yields the last run and event ids before the test."""
    _sensor(stack, "stop")
    try:
        _wait_for_child_runs_to_finish(stack)
        for template in (PARENT, CHILD):
            stack.clear_blob(BUCKET, _datasets_prefix(template))
            stack.clear_blob(BUCKET, _raw_prefix(template))
            stack.sql(
                "de_apps", f"delete from catalog.versions where key = '{template}'"
            )
            stack.exec(
                RUNNER, "dagster", "asset", "wipe", "--noprompt", f"ingest/{template}",
                workdir="/app/data-engineering/apps/dagster",
            )  # fmt: skip
        stack.sql(
            "dagster",
            "delete from dynamic_partitions "
            f"where partitions_def_name = '{PARTITIONS_DEF}'",
        )
        assert stack.list_blob(BUCKET, _datasets_prefix(CHILD)) == []
        last_run, last_event = (
            int(stack.sql("dagster", f"select coalesce(max(id), 0) from {table}")[0][0])
            for table in ("runs", "event_logs")
        )
    finally:
        _sensor(stack, "start")
    yield last_run, last_event


def test_parent_archive_ingests_the_child_at_its_version(
    stack: Stack, cleared: tuple[int, int]
):
    after, after_event = cleared

    _ingest_parent(stack, V1)

    # The child's automation sensor launches its ingest at v1, which reads the parent's v1.
    child = _datasets_prefix(CHILD)
    expected = [f"{child}{V1}/{CHILD}.parquet", f"{child}{V1}/config.json"]
    deadline = time.time() + CHILD_TIMEOUT
    while stack.list_blob(BUCKET, child) != expected and time.time() < deadline:
        time.sleep(3)
    assert stack.list_blob(BUCKET, child) == expected, _child_runs(stack, after)
    config = json.loads(stack.read_blob(BUCKET, f"{child}{V1}/config.json"))
    assert config["version"] == V1
    assert config["source"]["source"]["key"] == PARENT

    while _child_runs(stack, after) != [(V1, "SUCCESS")] and time.time() < deadline:
        time.sleep(2)
    assert _child_runs(stack, after) == [(V1, "SUCCESS")]
    # The run reported it (the mirror may have too, if it listed the archive first).
    reported = _child_materializations(stack, after_event)
    assert {p for p, _ in reported} == {V1}, reported
    assert [p for p, source in reported if source != "runless"] == [V1], reported

    # Once per version: later ticks launch nothing more.
    time.sleep(SETTLE_SECONDS)
    assert _child_runs(stack, after) == [(V1, "SUCCESS")]
    assert stack.list_blob(BUCKET, child) == expected

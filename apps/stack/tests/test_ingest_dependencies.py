"""Ingest dependencies, per apps/dagster/SPEC.md: when a parent template archives version v, its
child is ingested at v, once, by the ingest automation sensor, in the child's pool.

Parent: bpl_libraries_inbox_test, its source files in the seed (see test_ingest.py). Child:
bpl_libraries_inbox_test_child, whose source is the parent's archive at the child's version. Both
are stack-only templates (apps/stack/ingest_templates/)."""

import json
import time

import pytest
from conftest import Stack

PARENT = "bpl_libraries_inbox_test"
CHILD = "bpl_libraries_inbox_test_child"
V1 = "20261201"
BUCKET = "recipes"
# The family's partitions: the child shares its parent's.
PARTITIONS_DEF = f"ingest__{PARENT}"
# Seconds to wait for the child's run: a few sensor ticks (5s in the stack) and an ingest.
CHILD_TIMEOUT = 240
# Ticks to wait for a second run that shouldn't come.
SETTLE_TICKS = 2
SENSOR = "ingest_automation"
# Dagster tags a run with each pool its steps are in.
POOL_TAG = f".dagster/pool/ingest:{CHILD}"

_ASSET_NODES = """
import json, urllib.request
query = "{ assetNodes { assetKey { path } groupName dependencyKeys { path } dependedByKeys { path } } }"
request = urllib.request.Request(
    "http://de-dagster:3000/graphql",
    data=json.dumps({"query": query}).encode(),
    headers={"Content-Type": "application/json"},
)
nodes = json.load(urllib.request.urlopen(request, timeout=60))["data"]["assetNodes"]
print(json.dumps({
    "/".join(n["assetKey"]["path"]): {
        "group": n["groupName"],
        "deps": sorted("/".join(k["path"]) for k in n["dependencyKeys"]),
        "dependents": sorted("/".join(k["path"]) for k in n["dependedByKeys"]),
    }
    for n in nodes
}))
"""


def _datasets_prefix(dataset: str) -> str:
    return f"ingest/datasets/{dataset}/"


def _raw_prefix(template: str) -> str:
    return f"ingest/raw/{template}/"


def _ingest_parent(stack: Stack, version: str) -> None:
    request = {"template": PARENT, "version": version, "push": True}
    stack.execute_job(
        "ingest", {"ops": {"run_ingest": {"config": {"request": request}}}}
    )


def _child_runs(stack: Stack, after: int = 0) -> list[tuple[str, str]]:
    """(partition, status) of the runs in the child's pool since run id `after`, oldest
    first."""
    rows = stack.sql(
        "dagster",
        "select coalesce(p.value, ''), r.status from runs r "
        f"join run_tags t on t.run_id = r.run_id and t.key = '{POOL_TAG}' "
        "left join run_tags p on p.run_id = r.run_id and p.key = 'dagster/partition' "
        f"where r.id > {after} order by r.id",
    )
    return [(r[0], r[1]) for r in rows]


def _sensor_runs(stack: Stack, after: int) -> list[str]:
    """The sensor names tagged on the child's runs since run id `after`."""
    rows = stack.sql(
        "dagster",
        "select coalesce(s.value, '') from runs r "
        f"join run_tags t on t.run_id = r.run_id and t.key = '{POOL_TAG}' "
        "left join run_tags s on s.run_id = r.run_id and s.key = 'dagster/sensor_name' "
        f"where r.id > {after} order by r.id",
    )
    return [r[0] for r in rows]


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


def _wait_for_child_runs_to_finish(stack: Stack) -> None:
    """Child runs launched earlier (test_ingest archives the parent) mustn't write while this
    test runs. With the sensor stopped, wait out the ones in flight."""
    stack.wait_for_tick_in_flight(SENSOR)  # a tick already under way submits its runs
    deadline = time.time() + CHILD_TIMEOUT
    while time.time() < deadline:
        if not any(
            s in ("QUEUED", "NOT_STARTED", "STARTING", "STARTED")
            for _, s in _child_runs(stack)
        ):
            return
        time.sleep(1)
    raise AssertionError(f"{CHILD} runs still in flight: {_child_runs(stack)}")


@pytest.fixture
def cleared(stack: Stack):
    """Nothing archived, catalogued or reported for the parent or the child, no child runs in
    flight. Yields the last run and event ids before the test."""
    stack.sensor_status(SENSOR, "STOPPED")
    try:
        _wait_for_child_runs_to_finish(stack)
        for template in (PARENT, CHILD):
            stack.clear_blob(BUCKET, _datasets_prefix(template))
            stack.clear_blob(BUCKET, _raw_prefix(template))
            stack.sql(
                "de_apps", f"delete from catalog.versions where key = '{template}'"
            )
            stack.wipe(f"ingest/{template}")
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
        stack.sensor_status(SENSOR, "RUNNING")
    yield last_run, last_event


def test_parent_archive_ingests_the_child_at_its_version(
    stack: Stack, cleared: tuple[int, int]
):
    after, after_event = cleared

    _ingest_parent(stack, V1)

    # The automation sensor launches the child's ingest at v1, in its pool, which reads the
    # parent's v1.
    child = _datasets_prefix(CHILD)
    expected = [f"{child}{V1}/{CHILD}.parquet", f"{child}{V1}/config.json"]
    deadline = time.time() + CHILD_TIMEOUT
    while stack.list_blob(BUCKET, child) != expected and time.time() < deadline:
        time.sleep(1)
    assert stack.list_blob(BUCKET, child) == expected, _child_runs(stack, after)
    config = json.loads(stack.read_blob(BUCKET, f"{child}{V1}/config.json"))
    assert config["version"] == V1
    assert config["source"]["source"]["key"] == PARENT

    while _child_runs(stack, after) != [(V1, "SUCCESS")] and time.time() < deadline:
        time.sleep(1)
    assert _child_runs(stack, after) == [(V1, "SUCCESS")]
    # Launched by the one automation sensor, which tags its runs with its name.
    assert _sensor_runs(stack, after) == [SENSOR]
    # The run reported it (the mirror may have too, if it listed the archive first).
    reported = _child_materializations(stack, after_event)
    assert {p for p, _ in reported} == {V1}, reported
    assert [p for p, source in reported if source != "runless"] == [V1], reported

    # Once per version: later ticks launch nothing more.
    stack.wait_for_ticks(SENSOR, n=SETTLE_TICKS)
    assert _child_runs(stack, after) == [(V1, "SUCCESS")]
    assert stack.list_blob(BUCKET, child) == expected


def test_the_webserver_has_the_lineage_edge(stack: Stack):
    """The UI draws lineage from the webserver's asset nodes: the child's dependency on its
    parent is there, and the child is in its own group, so the edge shows between collapsed
    groups too."""
    nodes = json.loads(stack.python(_ASSET_NODES))
    child, parent = nodes[f"ingest/{CHILD}"], nodes[f"ingest/{PARENT}"]
    assert child["deps"] == [f"ingest/{PARENT}"]
    assert f"ingest/{CHILD}" in parent["dependents"]
    assert (parent["group"], child["group"]) == ("ingest", "ingest_dependents")

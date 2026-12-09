"""Ingest group schedules, per apps/dagster/SPEC.md: a group's schedule launches one `ingest` run
per template, naming no version; the source reports it. The first tick archives it and reports
the partition; the next exits early in dcpy: nothing written, nothing reported.

The group, `stack_test`, is registered by the stack's overlay (apps/stack/dcpy_setup.py), with one
template, stack_scheduled_ingest_test, which reads the seeded qpl_libraries archive (20260708) from
edm.recipes.datasets. Its schedule is stopped, like every group's, so the test evaluates a tick
the way the daemon would and executes each run request with the `dagster` CLI."""

import json

import pytest
from conftest import RUNNER, Stack

SCHEDULE = "ingest_stack_test"
GROUP = "stack_test"
TEMPLATE = "stack_scheduled_ingest_test"
DATASET = TEMPLATE
VERSION = "20260708"  # the seeded qpl_libraries version
BUCKET = "edm-recipes"
DATASETS_PREFIX = f"ingest/datasets/{DATASET}/"
RAW_PREFIX = f"ingest/raw/{TEMPLATE}/"
ASSET_KEY = json.dumps(["ingest", DATASET])
PARTITIONS_DEF = f"ingest__{DATASET}"


def _tick(stack: Stack, n: int) -> list[str]:
    """Evaluate a tick of the group's schedule and execute its run requests. Returns their
    run ids."""
    tick = stack.schedule_tick(SCHEDULE)
    assert tick["default_status"] == "STOPPED"
    requests = tick["requests"]
    for i, request in enumerate(requests):
        path = f"/tmp/ingest_schedule_{n}_{i}.json"
        stack.exec(
            RUNNER, "sh", "-c", f"cat > {path}", input=json.dumps(request["run_config"])
        )
        stack.dagster(
            "job", "execute", "-m", "definitions", "-a", "defs", "-j", "ingest",
            "--config", path, "--tags", json.dumps(request["tags"]),
        )  # fmt: skip
    return [r["tags"]["template"] for r in requests]


def _runs(stack: Stack) -> list[tuple[str, str, str]]:
    """(run id, template, status) of the group's ingest runs, oldest first."""
    rows = stack.sql(
        "dagster",
        "select r.run_id, t.value, r.status from runs r "
        "join run_tags g on g.run_id = r.run_id and g.key = 'ingest_group' "
        "join run_tags t on t.run_id = r.run_id and t.key = 'template' "
        f"where r.pipeline_name = 'ingest' and g.value = '{GROUP}' order by r.id",
    )
    return [(r[0], r[1], r[2]) for r in rows]


def _partitions(stack: Stack) -> list[str]:
    rows = stack.sql(
        "dagster",
        "select partition from dynamic_partitions "
        f"where partitions_def_name = '{PARTITIONS_DEF}' order by 1",
    )
    return [r[0] for r in rows]


def _materializations(stack: Stack) -> list[tuple[str, str]]:
    """(partition, run id, or 'runless' from the mirror sensor), oldest first."""
    rows = stack.sql(
        "dagster",
        "select partition, coalesce(nullif(run_id, ''), 'runless') from event_logs "
        "where dagster_event_type = 'ASSET_MATERIALIZATION' "
        f"and asset_key = '{ASSET_KEY}' order by id",
    )
    return [(r[0], r[1]) for r in rows]


@pytest.fixture
def cleared(stack: Stack) -> Stack:
    """Nothing archived, catalogued or reported for the dataset."""
    stack.clear_blob(BUCKET, DATASETS_PREFIX)
    stack.clear_blob(BUCKET, RAW_PREFIX)
    stack.sql("de_apps", f"delete from catalog.versions where key = '{DATASET}'")
    stack.dagster("asset", "wipe", "--noprompt", f"ingest/{DATASET}")
    stack.sql(
        "dagster",
        f"delete from dynamic_partitions where partitions_def_name = '{PARTITIONS_DEF}'",
    )
    assert stack.list_blob(BUCKET, DATASETS_PREFIX) == []
    assert _materializations(stack) == []
    return stack


def test_group_schedule(cleared: Stack):
    stack = cleared
    runs_before = {r[0] for r in _runs(stack)}

    # First tick: one run per template, which archives the source's version and reports it.
    assert _tick(stack, 1) == [TEMPLATE]
    first = [r for r in _runs(stack) if r[0] not in runs_before]
    assert [(t, s) for _, t, s in first] == [(TEMPLATE, "SUCCESS")]
    assert stack.list_blob(BUCKET, DATASETS_PREFIX) == [
        f"{DATASETS_PREFIX}{VERSION}/config.json",
        f"{DATASETS_PREFIX}{VERSION}/{DATASET}.parquet",
    ]
    assert stack.list_blob(BUCKET, RAW_PREFIX) != []
    assert _partitions(stack) == [VERSION]
    # Reported in the run (the mirror sensor may have reported it too, if it ticked first).
    assert (VERSION, first[0][0]) in _materializations(stack)

    # Second tick: another run per template; dcpy exits early, so nothing is downloaded,
    # written or reported.
    # (Its own files only: automation sensors may ingest other templates meanwhile.)
    before = {
        **stack.list_blob_times(BUCKET, DATASETS_PREFIX),
        **stack.list_blob_times(BUCKET, RAW_PREFIX),
    }
    assert _tick(stack, 2) == [TEMPLATE]
    second = [r for r in _runs(stack) if r[0] not in runs_before and r not in first]
    assert [(t, s) for _, t, s in second] == [(TEMPLATE, "SUCCESS")]
    assert {
        **stack.list_blob_times(BUCKET, DATASETS_PREFIX),
        **stack.list_blob_times(BUCKET, RAW_PREFIX),
    } == before
    assert _partitions(stack) == [VERSION]
    assert [p for p, run in _materializations(stack) if run == second[0][0]] == []

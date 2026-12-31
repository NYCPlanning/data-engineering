"""Distribute runs go one at a time, across products (the `distribute` pool, apps/dagster/
dagster.yaml): two dry-run distribute runs for different products are queued together, and the
second starts only after the first has finished. Dry runs list destinations and push nothing;
no data is seeded."""

import json
import time

import pytest
from conftest import Stack

# product, version, destinations: the stack's own, and one with Open Data destinations
REQUESTS = [
    {"product": "template", "version": "24Q3", "destination_ids": ["stack_blob"]},
    {"product": "colp", "version": "2026", "datasets": ["colp"]},
]
RUNS_TIMEOUT = 180
POOL_TAG = ".dagster/pool/distribute"

_LAUNCH = """
import json, os, sys
os.environ["DAGSTER_URL"] = "http://de-dagster:3000"
from dcpy.lifecycle.launch import requests, runs
backend = runs.get_backend()
print(json.dumps([
    requests.launch("distribute", {**r, "dry_run": True}, backend).run_id
    for r in json.loads(sys.argv[1])
]))
"""


def _forget_runs(stack: Stack) -> None:
    products = ", ".join(f"'{r['product']}'" for r in REQUESTS)
    stack.sql(
        "dagster",
        "delete from runs where pipeline_name = 'distribute' and run_id in "
        f"(select run_id from run_tags where key = 'product' and value in ({products}))",
    )


# Dagster creates a pool's default limit the first time the queue sees a run in it, after it has
# read which pools have limits: that first batch is dequeued unlimited. On a fresh stack these
# can be its first distribute runs, so create the limit first, as an earlier distribute would.
_INIT_POOL = """
from dagster import DagsterInstance
instance = DagsterInstance.get()  # the storage holds it by weakref
instance.event_log_storage.initialize_concurrency_limit_to_default("distribute")
"""


@pytest.fixture
def cleared(stack: Stack) -> Stack:
    _forget_runs(stack)
    stack.python(_INIT_POOL)
    yield stack
    _forget_runs(stack)


def _events(stack: Stack, run_ids: list[str]) -> dict[str, dict[str, float]]:
    """Per run, the epoch seconds of its start and its end."""
    ids = ", ".join(f"'{r}'" for r in run_ids)
    rows = stack.sql(
        "dagster",
        "select run_id, dagster_event_type, extract(epoch from timestamp) from event_logs "
        f"where run_id in ({ids}) and dagster_event_type in "
        "('PIPELINE_START', 'PIPELINE_SUCCESS', 'PIPELINE_FAILURE')",
    )
    events: dict[str, dict[str, float]] = {}
    for run_id, event, seconds in rows:
        events.setdefault(run_id, {})[
            "start" if event == "PIPELINE_START" else "end"
        ] = float(seconds)
    return events


def test_distribute_runs_do_not_overlap(cleared: Stack):
    stack = cleared
    run_ids = json.loads(stack.python(_LAUNCH, json.dumps(REQUESTS)))
    assert len(set(run_ids)) == 2

    deadline = time.time() + RUNS_TIMEOUT
    events: dict[str, dict[str, float]] = {}
    while time.time() < deadline:
        events = _events(stack, run_ids)
        if len(events) == 2 and all(
            set(e) == {"start", "end"} for e in events.values()
        ):
            break
        time.sleep(1)
    assert len(events) == 2 and all(set(e) == {"start", "end"} for e in events.values())

    statuses = stack.sql(
        "dagster",
        "select status from runs where run_id in "
        f"({', '.join(repr(r) for r in run_ids)})",
    )
    assert statuses == [["SUCCESS"], ["SUCCESS"]]
    tags = stack.sql(
        "dagster",
        "select count(*) from run_tags where key = '" + POOL_TAG + "' "
        f"and run_id in ({', '.join(repr(r) for r in run_ids)})",
    )
    assert tags == [["2"]]

    first, second = sorted(events.values(), key=lambda e: e["start"])
    assert second["start"] >= first["end"]

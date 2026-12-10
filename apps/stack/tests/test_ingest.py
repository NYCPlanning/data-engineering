"""Ingest, per apps/dagster/SPEC.md: the `ingest` job archives versions of an inbox template and
reports them as partitions of its dataset asset, exits early for a version that's archived
already (comprehensive tier), and the mirror sensor picks up a version archived outside Dagster.

The template's source files are in the seed: edm-recipes/inbox/qa_app/inbox/
bpl_libraries_inbox_test/<version>/bpl_libraries.csv, for 20261201 (v1), 20261202 (v2) and
20261203 (v3, archived with the dcpy CLI)."""

import json
import time

import pytest
from conftest import Stack

TEMPLATE = "bpl_libraries_inbox_test"
DATASET = TEMPLATE
V1, V2, V3 = "20261201", "20261202", "20261203"
BUCKET = "edm-recipes"
DATASETS_PREFIX = f"ingest/datasets/{DATASET}/"
RAW_PREFIX = f"ingest/raw/{TEMPLATE}/"
ASSET_KEY = json.dumps(["ingest", DATASET])
PARTITIONS_DEF = f"ingest__{DATASET}"
# Seconds to wait for the mirror sensor (it ticks every few seconds in the stack).
MIRROR_TIMEOUT = 120


def _ingest(stack: Stack, version: str) -> None:
    request = {"template": TEMPLATE, "version": version, "push": True}
    stack.execute_job(
        "ingest", {"ops": {"run_ingest": {"config": {"request": request}}}}
    )


def _partitions(stack: Stack) -> list[str]:
    rows = stack.sql(
        "dagster",
        "select partition from dynamic_partitions "
        f"where partitions_def_name = '{PARTITIONS_DEF}' order by 1",
    )
    return [r[0] for r in rows]


def _materializations(stack: Stack) -> list[tuple[str, str]]:
    """(partition, where it came from: the job's run, or the mirror sensor), oldest first."""
    rows = stack.sql(
        "dagster",
        "select partition, coalesce(nullif(run_id, ''), 'runless') from event_logs "
        "where dagster_event_type = 'ASSET_MATERIALIZATION' "
        f"and asset_key = '{ASSET_KEY}' order by id",
    )
    return [(r[0], r[1]) for r in rows]


def _catalog_versions(stack: Stack) -> list[str]:
    rows = stack.sql(
        "de_apps",
        f"select version from catalog.versions where key = '{DATASET}' order by 1",
    )
    return [r[0] for r in rows]


@pytest.fixture
def cleared(stack: Stack) -> Stack:
    """Nothing archived, catalogued or reported for the dataset."""
    stack.clear_blob(BUCKET, DATASETS_PREFIX)
    stack.clear_blob(BUCKET, RAW_PREFIX)
    stack.sql("de_apps", f"delete from catalog.versions where key = '{DATASET}'")
    stack.wipe(f"ingest/{DATASET}")
    stack.sql(
        "dagster",
        f"delete from dynamic_partitions where partitions_def_name = '{PARTITIONS_DEF}'",
    )
    assert stack.list_blob(BUCKET, DATASETS_PREFIX) == []
    assert _materializations(stack) == []
    return stack


@pytest.mark.parametrize(
    "thorough",
    [False, pytest.param(True, marks=pytest.mark.comprehensive)],
    ids=["smoke", "comprehensive"],
)
def test_ingest(cleared: Stack, thorough: bool):
    """Smoke: v1 archived and reported, v3 mirrored. Comprehensive: v2 then v1 (an older
    version after a newer one), and v2 again, which exits early."""
    stack = cleared
    versions = [V2, V1] if thorough else [V1]

    # Each archived, catalogued, and a partition of the dataset asset.
    for version in versions:
        _ingest(stack, version)
    done = sorted(versions)
    archived = stack.list_blob(BUCKET, DATASETS_PREFIX)
    assert archived == [
        f"{DATASETS_PREFIX}{v}/{name}"
        for v in done
        for name in (f"{DATASET}.parquet", "config.json")
    ]
    assert not any("/latest/" in k for k in stack.list_blob(BUCKET, "ingest/"))
    assert _catalog_versions(stack) == done
    assert _partitions(stack) == done
    reported = _materializations(stack)
    assert {p for p, _ in reported} == set(done)
    # The job reported them in its runs (the mirror may have too, if it ticked first).
    assert {p for p, source in reported if source != "runless"} == set(done)

    if thorough:
        # v2 again: dcpy exits early. Nothing rewritten, nothing reported.
        # (Its own files only: the child template, bpl_libraries_inbox_test_child, is ingested
        # after it, by its automation sensor.)
        before = stack.list_blob_times(BUCKET, DATASETS_PREFIX)
        raw_before = stack.list_blob(BUCKET, RAW_PREFIX)
        _ingest(stack, V2)
        assert stack.list_blob_times(BUCKET, DATASETS_PREFIX) == before
        assert stack.list_blob(BUCKET, RAW_PREFIX) == raw_before
        assert _materializations(stack) == reported

    # v3, archived with the dcpy CLI outside Dagster: the mirror sensor adds its partition.
    stack.dcpy("lifecycle", "scripts", "ingest", TEMPLATE, "-v", V3, "-s")
    assert _catalog_versions(stack) == [*done, V3]
    deadline = time.time() + MIRROR_TIMEOUT
    while V3 not in _partitions(stack) and time.time() < deadline:
        time.sleep(1)
    assert _partitions(stack) == [*done, V3]
    while (V3, "runless") not in _materializations(stack) and time.time() < deadline:
        time.sleep(1)
    assert (V3, "runless") in _materializations(stack)

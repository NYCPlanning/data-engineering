"""The version catalog's daily refresh, per apps/dagster/SPEC.md (Migration): until recipes move,
GitHub Actions ingests to DigitalOcean can't write through to Azure's catalog, so the
`version_catalog_daily` schedule (on by default) materializes `version_catalog`, which sweeps
every store in DCPY_CATALOG_STORES into catalog.versions: in the stack, edm.recipes.datasets
(recipes/ingest/datasets/) and do.edm.recipes.datasets (digitalocean-recipes/datasets/, standing in
for DigitalOcean).

Seeded: qpl_libraries 20260708 in the first, stack_do_seed 20250601 in the second."""

import json

import pytest
from conftest import Stack

SCHEDULE = "version_catalog_daily"
ASSET = "version_catalog"
SEEDED = [
    ("do.edm.recipes.datasets", "stack_do_seed", "20250601", "t"),
    ("edm.recipes.datasets", "qpl_libraries", "20260708", "t"),
]
# Not in the store. Under the DigitalOcean store, which the ingest mirror sensor doesn't read,
# so it never becomes a partition.
GONE = ("do.edm.recipes.datasets", "stack_do_seed", "19990101")
KEYS = "('qpl_libraries', 'stack_do_seed')"


def _rows(stack: Stack) -> list[tuple[str, ...]]:
    rows = stack.sql(
        "de_apps",
        "select store, key, version, is_latest from catalog.versions "
        f"where domain = 'ingest' and key in {KEYS} order by 1, 2, 3",
    )
    return [tuple(r) for r in rows]


def _materializations(stack: Stack) -> int:
    rows = stack.sql(
        "dagster",
        "select count(*) from event_logs where dagster_event_type = 'ASSET_MATERIALIZATION' "
        f"and asset_key = '{json.dumps([ASSET])}'",
    )
    return int(rows[0][0])


@pytest.fixture
def cleared(stack: Stack) -> Stack:
    """No catalog rows for the seeded datasets, and one for a version that isn't in the store
    (an archive deleted since the last sweep)."""
    stack.sql("de_apps", f"delete from catalog.versions where key in {KEYS}")
    store, key, version = GONE
    stack.sql(
        "de_apps",
        "insert into catalog.versions (domain, store, key, version) "
        f"values ('ingest', '{store}', '{key}', '{version}')",
    )
    assert _rows(stack) == [(*GONE, "f")]
    return stack


def test_daily_refresh(cleared: Stack):
    stack = cleared

    # The schedule runs by default, and a tick materializes version_catalog.
    tick = stack.schedule_tick(SCHEDULE)
    assert tick["default_status"] == "RUNNING"
    assert [r["assets"] for r in tick["requests"]] == [[ASSET]]

    before = _materializations(stack)
    stack.dagster(
        "asset", "materialize", "-m", "definitions", "-a", "defs", "--select", ASSET
    )
    assert _materializations(stack) == before + 1

    # Both stores swept: the seeded versions are in, the deleted one is out.
    assert _rows(stack) == SEEDED

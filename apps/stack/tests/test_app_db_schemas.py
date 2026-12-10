"""App database schemas (dcpy.services.migrations), migrated by Dagster: from an empty catalog
schema, the `app_db_schemas_pending` sensor launches `app_db_schemas` and the catalog's tables
come back; the manual `downgrade_app_schema` job takes them away again; materializing the
asset's partition brings them back.

stack-init upgrades every set after seeding, so the stack starts migrated. The sensor is
stopped while the test downgrades, and started again at the end, as it is by default."""

import json
import time

import pytest
from conftest import RUNNER, Stack

SET = "catalog"
SENSOR = "app_db_schemas_pending"
DEFS = ["-m", "definitions", "-a", "defs"]
WAIT_SECONDS = 240


def _head(stack: Stack) -> str:
    out = stack.exec(
        RUNNER, "python", "-m", "dcpy.services", "migrations", "current",
        "--set", SET,
    ).stdout  # fmt: skip
    line = next(ln for ln in out.splitlines() if ln.startswith(f"{SET}\t"))
    return dict(f.split("=", 1) for f in line.split("\t")[1:])["head"]


def _version(stack: Stack) -> list[str]:
    return [
        r[0]
        for r in stack.sql("de_apps", "select version_num from catalog.alembic_version")
    ]


def _tables(stack: Stack) -> set[str]:
    rows = stack.sql(
        "de_apps", "select tablename from pg_tables where schemaname = 'catalog'"
    )
    return {r[0] for r in rows}


def _materializations(stack: Stack) -> int:
    rows = stack.sql(
        "dagster",
        "select count(*) from event_logs where dagster_event_type = 'ASSET_MATERIALIZATION' "
        f"""and asset_key = '["app_db_schemas"]' and partition = '{SET}'""",
    )
    return int(rows[0][0])


def _downgrade(stack: Stack, revision: str) -> None:
    config = {
        "ops": {"downgrade_schema": {"config": {"set": SET, "revision": revision}}}
    }
    path = "/tmp/downgrade_app_schema.json"
    stack.exec(RUNNER, "sh", "-c", f"cat > {path}", input=json.dumps(config))
    stack.dagster(
        "job", "execute", *DEFS, "-j", "downgrade_app_schema", "--config", path
    )


def _sensor(stack: Stack, action: str) -> None:
    stack.dagster("sensor", action, *DEFS, SENSOR)


@pytest.fixture
def sensor_stopped(stack: Stack):
    _sensor(stack, "stop")
    yield stack
    _sensor(stack, "start")


def test_round_trip(sensor_stopped: Stack):
    stack = sensor_stopped
    head = _head(stack)
    assert _version(stack) == [head]
    migrated = _tables(stack)
    assert {"alembic_version", "versions"} <= migrated

    # Empty: every revision undone, the schema and its version table kept.
    _downgrade(stack, "base")
    assert _version(stack) == []
    assert _tables(stack) == {"alembic_version"}

    # The sensor finds the set behind its head and launches app_db_schemas for it.
    before = _materializations(stack)
    _sensor(stack, "start")
    deadline = time.monotonic() + WAIT_SECONDS
    while _version(stack) != [head] and time.monotonic() < deadline:
        time.sleep(3)
    assert _version(stack) == [head]
    assert _tables(stack) == migrated
    while _materializations(stack) == before and time.monotonic() < deadline:
        time.sleep(2)
    assert _materializations(stack) == before + 1
    _sensor(stack, "stop")
    by_sensor = before + 1

    # The manual downgrade job removes them; materializing the partition restores them.
    _downgrade(stack, "base")
    assert _tables(stack) == {"alembic_version"}
    stack.dagster(
        "asset", "materialize", *DEFS, "--select", "app_db_schemas", "--partition", SET
    )
    assert _version(stack) == [head]
    assert _tables(stack) == migrated
    assert _materializations(stack) > by_sensor

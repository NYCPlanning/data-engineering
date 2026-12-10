"""Smoke test: Dagster migrates app database schemas (dcpy.services.migrations). The real
coverage, upgrade/downgrade round trips per revision, is in
apps/dcpy_integration_tests/services/test_migrations.py.

With the catalog downgraded to base (the runner's CLI), the `app_db_schemas_pending` sensor wants
`app_db_schemas` partition `catalog`, and materializing it brings the tables back. Two `dagster`
calls, no waiting. Teardown upgrades the catalog to head, pass or fail, so later tests see it
migrated.

The daemon runs the same sensor (once a minute), so its tick can land between the downgrade and
the preview and launch the upgrade itself. Either way the sensor asked for it: the preview
requests one run, or there's already a run tagged base -> head for the set."""

import pytest
from conftest import RUNNER, Stack

SET = "catalog"
SENSOR = "app_db_schemas_pending"
DEFS = ["-m", "definitions", "-a", "defs"]


def _migrations(stack: Stack, *args: str) -> str:
    return stack.exec(
        RUNNER, "python", "-m", "dcpy.services", "migrations", *args
    ).stdout


def _tables(stack: Stack) -> set[str]:
    rows = stack.sql(
        "de_apps", "select tablename from pg_tables where schemaname = 'catalog'"
    )
    return {r[0] for r in rows}


def _version(stack: Stack) -> list[str]:
    rows = stack.sql("de_apps", "select version_num from catalog.alembic_version")
    return [r[0] for r in rows]


def _sensor_launched_upgrade(stack: Stack, head: str) -> bool:
    rows = stack.sql(
        "dagster",
        "select count(*) from run_tags s "
        "join run_tags f on f.run_id = s.run_id and f.key = 'app_db_schemas/from' "
        "join run_tags t on t.run_id = s.run_id and t.key = 'app_db_schemas/to' "
        f"where s.key = 'app_db_schemas/set' and s.value = '{SET}' "
        f"and f.value = 'base' and t.value = '{head}'",
    )
    return int(rows[0][0]) > 0


@pytest.fixture
def at_base(stack: Stack):
    out = _migrations(stack, "current", "--set", SET)
    line = next(ln for ln in out.splitlines() if ln.startswith(f"{SET}\t"))
    head = dict(f.split("=", 1) for f in line.split("\t")[1:])["head"]
    assert _version(stack) == [head]
    migrated = _tables(stack)
    assert {"alembic_version", "versions"} <= migrated
    already_launched = _sensor_launched_upgrade(stack, head)

    _migrations(stack, "downgrade", "--set", SET, "--to", "base")
    try:
        yield head, migrated, already_launched
    finally:
        _migrations(stack, "upgrade", "--set", SET)


def test_sensor_and_asset_upgrade_the_catalog(stack: Stack, at_base):
    head, migrated, already_launched = at_base

    preview = stack.dagster("sensor", "preview", *DEFS, SENSOR).stdout
    requested = "returning run requests for 1 run(s)" in preview
    launched = not already_launched and _sensor_launched_upgrade(stack, head)
    assert requested or launched, preview

    stack.dagster(
        "asset", "materialize", *DEFS, "--select", "app_db_schemas", "--partition", SET
    )
    assert _version(stack) == [head]
    assert _tables(stack) == migrated

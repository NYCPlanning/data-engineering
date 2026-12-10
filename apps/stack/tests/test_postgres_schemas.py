"""The `postgres_schemas` asset: materializing it creates an expected build database
(`template`, in dcpy/gde/postgres_schemas.yml) when it's missing, and drops a build's schema
whose build is gone from the builds store, keeping one whose build is there and a schema of
neither kind. The schemas are in db-template, where template's recipe still sends its builds:
a legacy database, pruned but never created.

Branch-named schemas are left alone: the runner has no GHP_TOKEN."""

import pytest
from conftest import Stack

EXPECTED = "template"
DATABASE = "db-template"
PUBLISHING = "edm-publishing"
# Both well past the grace period, so only the builds store decides.
STALE_BUILD = "20200101T0000-24Q3"
LIVE_BUILD = "20200102T0000-24Q3"
STALE = "template_20200101t0000_24q3"
LIVE = "template_20200102t0000_24q3"
OTHER = "stack_postgres_schemas_test"
SEEDED = {STALE, f"{STALE}__tests", LIVE, OTHER}


def _materialize(stack: Stack, *, dry_run: bool = False) -> None:
    stack.materialize(
        "postgres_schemas",
        {"ops": {"postgres_schemas": {"config": {"dry_run": dry_run}}}},
    )


def _databases(stack: Stack) -> set[str]:
    return {r[0] for r in stack.sql("postgres", "select datname from pg_database")}


def _schemas(stack: Stack) -> set[str]:
    rows = stack.sql(DATABASE, "select nspname from pg_namespace")
    return {r[0] for r in rows} & SEEDED


def _materializations(stack: Stack) -> int:
    rows = stack.sql(
        "dagster",
        "select count(*) from event_logs where dagster_event_type = "
        """'ASSET_MATERIALIZATION' and asset_key = '["postgres_schemas"]'""",
    )
    return int(rows[0][0])


@pytest.mark.parametrize(
    "thorough",
    [False, pytest.param(True, marks=pytest.mark.comprehensive)],
    ids=["smoke", "comprehensive"],
)
def test_postgres_schemas(stack: Stack, thorough: bool):
    """Smoke: one materialization creates the database and prunes. Comprehensive: a dry run
    first, which drops nothing."""
    live_prefix = f"builds/template/{LIVE_BUILD}/"
    stack.clear_blob(PUBLISHING, f"builds/template/{STALE_BUILD}/")
    stack.clear_blob(PUBLISHING, live_prefix)
    stack.sql("postgres", f'drop database if exists "{EXPECTED}" with (force)')
    before = _materializations(stack)

    # A build in the store, and schemas owned by the build engine's role, as a build's are.
    stack.put_blob(PUBLISHING, f"{live_prefix}build/build_metadata.json", "{}")
    for schema in SEEDED:
        stack.sql(
            DATABASE,
            f'drop schema if exists "{schema}" cascade; '
            f'create schema "{schema}" authorization de_build; '
            f'create table "{schema}".t as select 1 as x; '
            f'alter table "{schema}".t owner to de_build',
        )
    assert _schemas(stack) == SEEDED

    if thorough:
        _materialize(stack, dry_run=True)
        assert _schemas(stack) == SEEDED

    _materialize(stack)
    try:
        # The missing expected database is created, with PostGIS.
        assert EXPECTED in _databases(stack)
        assert ["postgis"] in stack.sql(EXPECTED, "select extname from pg_extension")
        assert _materializations(stack) == before + (2 if thorough else 1)
        # The stale build's schemas are dropped; the live build's and the other stay.
        assert _schemas(stack) == {LIVE, OTHER}
        assert DATABASE in _databases(stack)
    finally:
        stack.clear_blob(PUBLISHING, live_prefix)
        for schema in (LIVE, OTHER):
            stack.sql(DATABASE, f'drop schema if exists "{schema}" cascade')

"""Every migration set against a live Postgres: upgrade head, downgrade base, upgrade head again.

Uses DCPY_CATALOG_TEST_PG_URL, by default the dev container's postgis service, for every set.
Drops and recreates each set's schema in that database, so never point it at a real one.
"""

import os
import subprocess
import sys

import psycopg2
import pytest

from dcpy.services import migrations

URL = os.environ.get(
    "DCPY_CATALOG_TEST_PG_URL", "postgresql://postgres:postgres@postgis:5432/postgres"
)
SETS = migrations.discover()


def _sql(query: str, params=()) -> list[tuple]:
    conn = psycopg2.connect(URL)
    try:
        with conn, conn.cursor() as cur:
            cur.execute(query, params)
            return cur.fetchall() if cur.description else []
    finally:
        conn.close()


def _drop(ms: migrations.MigrationSet) -> None:
    _sql(f'DROP SCHEMA IF EXISTS "{ms.schema}" CASCADE')


def _tables(ms: migrations.MigrationSet) -> set[str]:
    rows = _sql(
        "SELECT table_name FROM information_schema.tables WHERE table_schema = %s",
        (ms.schema,),
    )
    return {r[0] for r in rows}


@pytest.fixture(params=sorted(SETS))
def ms(request):
    ms = SETS[request.param]
    _drop(ms)
    yield ms
    _drop(ms)


@pytest.mark.comprehensive
def test_round_trip(ms):
    public_before = _sql("SELECT tablename FROM pg_tables WHERE schemaname = 'public'")

    migrations.upgrade(ms, url=URL)
    head = migrations.head(ms)
    assert migrations.current(ms, url=URL) == head
    at_head = _tables(ms)
    assert "alembic_version" in at_head
    assert at_head - {"alembic_version"}, "head creates nothing"

    migrations.downgrade(ms, "base", url=URL)
    assert migrations.current(ms, url=URL) is None
    # The schema and its (empty) version table stay; everything else is gone.
    assert _tables(ms) == {"alembic_version"}

    migrations.upgrade(ms, url=URL)
    assert migrations.current(ms, url=URL) == head
    assert _tables(ms) == at_head
    # Upgrading again is a no-op.
    migrations.upgrade(ms, url=URL)
    assert migrations.current(ms, url=URL) == head

    assert (
        _sql("SELECT tablename FROM pg_tables WHERE schemaname = 'public'")
        == public_before
    )


def _snapshot(ms: migrations.MigrationSet) -> set[tuple]:
    """The set's schema, minus Alembic's own table: columns, and indexes with their definitions."""
    columns = _sql(
        "SELECT table_name, column_name, data_type, is_nullable, column_default "
        "FROM information_schema.columns WHERE table_schema = %s AND table_name <> 'alembic_version'",
        (ms.schema,),
    )
    indexes = _sql(
        "SELECT indexname, indexdef FROM pg_indexes WHERE schemaname = %s "
        "AND tablename <> 'alembic_version'",
        (ms.schema,),
    )
    return {("column", *c) for c in columns} | {("index", *i) for i in indexes}


@pytest.mark.comprehensive
def test_each_revision_changes_the_schema_and_its_downgrade_undoes_it(ms):
    """Revision by revision: upgrade changes the schema (no empty revisions), and downgrade
    puts back exactly what was there before."""
    revs = [r.revision for r in migrations.revisions(ms)]
    snapshots = [_snapshot(ms)]
    for rev in revs:
        migrations.upgrade(ms, to=rev, url=URL)
        assert migrations.current(ms, url=URL) == rev
        snapshots.append(_snapshot(ms))
        assert snapshots[-1] != snapshots[-2], (
            f"{ms.name} {rev}: upgrade changed nothing"
        )
    for i in reversed(range(len(revs))):
        before = revs[i - 1] if i else None
        migrations.downgrade(ms, before or "base", url=URL)
        assert migrations.current(ms, url=URL) == before
        assert _snapshot(ms) == snapshots[i], (
            f"{ms.name} {revs[i]}: downgrade left changes"
        )


def test_concurrent_upgrades(ms):
    """Several processes at once (as from two runs): they queue on the set's advisory lock and
    apply each revision once. Processes, not threads: Alembic's context is process-global."""
    code = (
        "import sys; from dcpy.services import migrations; "
        "migrations.upgrade(migrations.get(sys.argv[1]), url=sys.argv[2])"
    )
    procs = [
        subprocess.Popen(
            [sys.executable, "-c", code, ms.name, URL],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        for _ in range(4)
    ]
    errors = [p.communicate()[1] for p in procs]
    assert [p.returncode for p in procs] == [0] * 4, errors
    assert migrations.current(ms, url=URL) == migrations.head(ms)

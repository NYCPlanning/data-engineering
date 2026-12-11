"""The DigitalOcean -> Azure migration's manifest (dcpy.gde.migrate_manifest) against a live
Postgres: the SQL behind the semantics python/gde/test/test_migrate_runs.py fakes.

Uses DCPY_CATALOG_TEST_PG_URL, by default the dev container's postgis service. Drops and
recreates the `do_azure_migration` schema there, so never point it at a real catalog.
"""

import os

import psycopg2
import pytest

from dcpy.gde import migrate_manifest as manifest
from dcpy.gde.migrate_manifest import Row

URL = os.environ.get(
    "DCPY_CATALOG_TEST_PG_URL", "postgresql://postgres:postgres@postgis:5432/postgres"
)


def _drop():
    conn = psycopg2.connect(URL)
    with conn, conn.cursor() as cur:
        cur.execute(f"DROP SCHEMA IF EXISTS {manifest.SCHEMA} CASCADE")
    conn.close()


@pytest.fixture
def db():
    _drop()
    manifest.ensure_schema(URL)
    yield URL
    _drop()


def _row(area: str, key: str, prefix: str, fingerprint: str = "f1") -> Row:
    return Row(
        area=area,
        key=key,
        version="1",
        source_bucket="do-bucket",
        source_prefix=prefix,
        dest_bucket="az-bucket",
        dest_prefix=prefix,
        objects=2,
        bytes=100,
        fingerprint=fingerprint,
    )


ROWS = [
    _row("publishing", "db-pluto", "db-pluto/publish/24v1/"),
    _row("datasets", "dpr_parks", "datasets/dpr_parks/1/"),
    _row("private", "private_ds", "datasets/private_ds/1/"),
]


def _statuses(db) -> dict[str, str]:
    return {r.source_prefix: r.status for r in manifest.rows(conn_url=db)}


def test_ensure_schema_is_idempotent(db):
    manifest.ensure_schema(db)
    manifest.upsert(ROWS, conn_url=db)
    manifest.ensure_schema(db)
    assert len(manifest.rows(conn_url=db)) == 3


def test_replan_keeps_statuses_and_reopens_changed_rows(db):
    counts = manifest.upsert(ROWS, conn_url=db)
    assert (counts.added, counts.reopened, counts.unchanged) == (3, 0, 0)
    assert set(_statuses(db).values()) == {"pending"}

    with manifest.Marker(db) as marker:
        by_prefix = {r.source_prefix: r for r in manifest.rows(conn_url=db)}
        marker.mark(by_prefix["db-pluto/publish/24v1/"], "copied")
        marker.mark(by_prefix["datasets/dpr_parks/1/"], "verified")
        marker.mark(by_prefix["datasets/private_ds/1/"], "failed", "boom")

    # Same files: statuses kept. A new folder: pending.
    new = _row("datasets", "dpr_parks", "datasets/dpr_parks/2/")
    counts = manifest.upsert([*ROWS, new], conn_url=db)
    assert (counts.added, counts.reopened, counts.unchanged) == (1, 0, 3)
    assert _statuses(db) == {
        "db-pluto/publish/24v1/": "copied",
        "datasets/dpr_parks/1/": "verified",
        "datasets/private_ds/1/": "failed",
        "datasets/dpr_parks/2/": "pending",
    }

    # Changed at DigitalOcean: a copied row is pending again, with a note.
    changed = _row("publishing", "db-pluto", "db-pluto/publish/24v1/", fingerprint="f2")
    counts = manifest.upsert([changed], conn_url=db)
    assert counts.reopened == 1
    row = manifest.rows(key="db-pluto", conn_url=db)[0]
    assert (row.status, row.error, row.fingerprint) == (
        "pending",
        "changed at DigitalOcean since it was copied",
        "f2",
    )

    # A new destination (a renamed bucket): a verified row is pending again, with a note.
    moved = _row("datasets", "dpr_parks", "datasets/dpr_parks/1/")
    moved.dest_bucket = "recipes"
    counts = manifest.upsert([moved], conn_url=db)
    assert counts.reopened == 1
    row = next(
        r
        for r in manifest.rows(key="dpr_parks", conn_url=db)
        if r.source_prefix == "datasets/dpr_parks/1/"
    )
    assert (row.status, row.error, row.dest_bucket) == (
        "pending",
        "destination changed since it was verified",
        "recipes",
    )


def test_marks_stamp_times(db):
    manifest.upsert(ROWS, conn_url=db)
    row = manifest.rows(key="dpr_parks", conn_url=db)[0]
    with manifest.Marker(db) as marker:
        marker.mark(row, "copied")
        marker.mark(row, "verified")
    row = manifest.rows(key="dpr_parks", conn_url=db)[0]
    assert row.status == "verified" and row.copied_at and row.verified_at
    assert row.planned_at is not None


def test_rows_keys_and_totals(db):
    manifest.upsert(ROWS, conn_url=db)
    with manifest.Marker(db) as marker:
        marker.mark(manifest.rows(key="private_ds", conn_url=db)[0], "copied")
    assert [r.key for r in manifest.rows(products=True, conn_url=db)] == ["db-pluto"]
    assert sorted(r.key for r in manifest.rows(products=False, conn_url=db)) == [
        "dpr_parks",
        "private_ds",
    ]
    assert [
        r.key for r in manifest.rows(statuses=["pending"], products=False, conn_url=db)
    ] == ["dpr_parks"]
    assert manifest.keys(products=False, conn_url=db) == ["dpr_parks", "private_ds"]
    assert manifest.keys(products=True, conn_url=db) == ["db-pluto"]
    found = manifest.totals(conn_url=db)
    assert {(t.area, t.status, t.rows, t.objects, t.bytes) for t in found} == {
        ("datasets", "pending", 1, 2, 100),
        ("private", "copied", 1, 2, 100),
        ("publishing", "pending", 1, 2, 100),
    }
    assert manifest.totals_metadata(found)["by_status"]["pending"] == {
        "rows": 2,
        "objects": 4,
        "bytes": 200,
    }


def test_unconfigured_fails_clearly(monkeypatch):
    monkeypatch.delenv(manifest.PG_URL_ENV_VAR, raising=False)
    with pytest.raises(manifest.ManifestNotConfigured, match=manifest.PG_URL_ENV_VAR):
        manifest.rows()

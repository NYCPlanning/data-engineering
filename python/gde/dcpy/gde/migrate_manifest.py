"""The DigitalOcean -> Azure migration's manifest: `do_azure_migration.items` in the version
catalog's database (DCPY_CATALOG_PG_URL; `de_apps` on Azure), one row per version folder (or
loose file) to copy, with its status: pending, copied, verified or failed.

Planning upserts rows (dcpy.gde.migrate_runs.plan): new ones are pending, existing ones keep
their status unless what DigitalOcean holds changed since. Copying reads a partition's rows and
marks each as it finishes. Progress is a query on the table (`totals`, the CLI's `show`).
Temporary, like the migration: its own schema, so dropping it is one statement.

Its DDL is one idempotent SQL file, migrate_manifest_schema.sql, run by `ensure_schema`.
"""

import os
from collections.abc import Iterable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass, fields
from datetime import datetime
from pathlib import Path
from typing import Literal

import psycopg2
from psycopg2.extras import execute_values

PG_URL_ENV_VAR = "DCPY_CATALOG_PG_URL"
SCHEMA = "do_azure_migration"
SCHEMA_FILE = Path(__file__).parent / "migrate_manifest_schema.sql"
CONNECT_TIMEOUT_SECONDS = 10

Status = Literal["pending", "copied", "verified", "failed"]
STATUSES: tuple[Status, ...] = ("pending", "copied", "verified", "failed")
PUBLISHING = "publishing"


class ManifestNotConfigured(RuntimeError):
    pass


def pg_url() -> str:
    url = (os.environ.get(PG_URL_ENV_VAR) or "").strip()
    if not url:
        raise ManifestNotConfigured(
            f"{PG_URL_ENV_VAR} isn't set: the migration's manifest lives in the version "
            "catalog's database"
        )
    return url


@contextmanager
def connect(conn_url: str | None = None) -> Iterator["psycopg2.extensions.connection"]:
    conn = psycopg2.connect(
        conn_url or pg_url(), connect_timeout=CONNECT_TIMEOUT_SECONDS
    )
    try:
        yield conn
    finally:
        conn.close()


def ensure_schema(conn_url: str | None = None) -> None:
    """Create the schema, table and index if they're missing (SCHEMA_FILE: all the manifest's
    DDL, idempotent)."""
    with connect(conn_url) as conn, conn, conn.cursor() as cur:
        cur.execute(SCHEMA_FILE.read_text())


@dataclass
class Row:
    area: str
    key: str
    version: str
    source_bucket: str
    source_prefix: str
    dest_bucket: str
    dest_prefix: str
    objects: int
    bytes: int
    fingerprint: str
    status: Status = "pending"
    error: str | None = None
    # Set by the database; ignored on write.
    planned_at: datetime | None = None
    copied_at: datetime | None = None
    verified_at: datetime | None = None

    @property
    def is_folder(self) -> bool:
        return self.source_prefix.endswith("/")


_COLUMNS = [f.name for f in fields(Row)]
_PLANNED = _COLUMNS[:10]


@dataclass
class UpsertCounts:
    added: int = 0
    reopened: int = 0  # copied or verified, changed at the source or destination since: pending again
    unchanged: int = 0


def upsert(rows: Iterable[Row], conn_url: str | None = None) -> UpsertCounts:
    """Record planned rows. New rows are pending; an existing row keeps its status, unless it
    isn't pending and its fingerprint changed (DigitalOcean holds something else now) or its
    destination did (e.g. a bucket renamed): then it's pending again, with a note in `error`."""
    rows = list(rows)
    counts = UpsertCounts()
    if not rows:
        return counts
    planned = ", ".join(_PLANNED)
    source_changed = "i.fingerprint IS DISTINCT FROM EXCLUDED.fingerprint"
    dest_changed = (
        "(i.dest_bucket, i.dest_prefix) IS DISTINCT FROM "
        "(EXCLUDED.dest_bucket, EXCLUDED.dest_prefix)"
    )
    changed = f"({source_changed} OR {dest_changed}) AND i.status <> 'pending'"
    with connect(conn_url) as conn, conn, conn.cursor() as cur:
        cur.execute(
            f"SELECT area, source_bucket, source_prefix, status, fingerprint, "
            f"dest_bucket, dest_prefix FROM {SCHEMA}.items"
        )
        existing = {
            (a, b, p): (st, (fp, db, dp)) for a, b, p, st, fp, db, dp in cur.fetchall()
        }
        execute_values(
            cur,
            f"""INSERT INTO {SCHEMA}.items AS i ({planned}) VALUES %s
            ON CONFLICT (area, source_bucket, source_prefix) DO UPDATE SET
                key = EXCLUDED.key,
                version = EXCLUDED.version,
                dest_bucket = EXCLUDED.dest_bucket,
                dest_prefix = EXCLUDED.dest_prefix,
                objects = EXCLUDED.objects,
                bytes = EXCLUDED.bytes,
                fingerprint = EXCLUDED.fingerprint,
                planned_at = now(),
                status = CASE WHEN {changed} THEN 'pending' ELSE i.status END,
                error = CASE
                    WHEN {changed} AND {source_changed}
                    THEN 'changed at DigitalOcean since it was ' || i.status
                    WHEN {changed}
                    THEN 'destination changed since it was ' || i.status
                    ELSE i.error END""",
            [tuple(getattr(r, c) for c in _PLANNED) for r in rows],
            page_size=1000,
        )
    for r in rows:
        old = existing.get((r.area, r.source_bucket, r.source_prefix))
        if old is None:
            counts.added += 1
        elif (
            old[1] != (r.fingerprint, r.dest_bucket, r.dest_prefix)
            and old[0] != "pending"
        ):
            counts.reopened += 1
        else:
            counts.unchanged += 1
    return counts


def rows(
    *,
    key: str | None = None,
    products: bool | None = None,
    statuses: Iterable[Status] | None = None,
    conn_url: str | None = None,
) -> list[Row]:
    """Rows, narrowed to one partition `key`, products (publishing) or recipes (the rest), and
    some statuses."""
    where: list[str] = ["true"]
    params: list = []
    if key is not None:
        where.append("key = %s")
        params.append(key)
    if products is not None:
        where.append("area = %s" if products else "area <> %s")
        params.append(PUBLISHING)
    if statuses is not None:
        where.append("status = ANY(%s)")
        params.append(list(statuses))
    with connect(conn_url) as conn, conn, conn.cursor() as cur:
        cur.execute(
            f"SELECT {', '.join(_COLUMNS)} FROM {SCHEMA}.items "
            f"WHERE {' AND '.join(where)} ORDER BY area, source_prefix",
            params,
        )
        return [Row(**dict(zip(_COLUMNS, r, strict=True))) for r in cur.fetchall()]


def keys(
    *,
    products: bool,
    statuses: Iterable[Status] | None = None,
    conn_url: str | None = None,
) -> list[str]:
    """The partitions: distinct keys of product rows, or of recipe rows, optionally only those
    with a row in one of `statuses`."""
    where = "area = %s" if products else "area <> %s"
    params: list = [PUBLISHING]
    if statuses is not None:
        where += " AND status = ANY(%s)"
        params.append(list(statuses))
    with connect(conn_url) as conn, conn, conn.cursor() as cur:
        cur.execute(
            f"SELECT DISTINCT key FROM {SCHEMA}.items WHERE {where} ORDER BY key",
            params,
        )
        return [r[0] for r in cur.fetchall()]


class Marker:
    """Marks rows as they finish, on one connection: `copied`, `verified` or `failed`."""

    def __init__(self, conn_url: str | None = None):
        self._cm = connect(conn_url)
        self.conn = self._cm.__enter__()

    def mark(self, row: Row, status: Status, error: str | None = None) -> None:
        stamp = {"copied": ", copied_at = now()", "verified": ", verified_at = now()"}
        with self.conn, self.conn.cursor() as cur:
            cur.execute(
                f"UPDATE {SCHEMA}.items SET status = %s, error = %s{stamp.get(status, '')} "
                "WHERE area = %s AND source_bucket = %s AND source_prefix = %s",
                (status, error, row.area, row.source_bucket, row.source_prefix),
            )
        row.status, row.error = status, error

    def close(self) -> None:
        self._cm.__exit__(None, None, None)

    def __enter__(self) -> "Marker":
        return self

    def __exit__(self, *exc) -> None:
        self.close()


@dataclass(frozen=True)
class Total:
    area: str
    status: str
    rows: int
    objects: int
    bytes: int


def totals(
    *, key: str | None = None, products: bool | None = None, conn_url: str | None = None
) -> list[Total]:
    """Rows, objects and bytes by area and status."""
    where: list[str] = ["true"]
    params: list = []
    if key is not None:
        where.append("key = %s")
        params.append(key)
    if products is not None:
        where.append("area = %s" if products else "area <> %s")
        params.append(PUBLISHING)
    with connect(conn_url) as conn, conn, conn.cursor() as cur:
        cur.execute(
            f"SELECT area, status, count(*), sum(objects), sum(bytes) FROM {SCHEMA}.items "
            f"WHERE {' AND '.join(where)} GROUP BY area, status ORDER BY area, status",
            params,
        )
        return [Total(a, s, n, int(o), int(b)) for a, s, n, o, b in cur.fetchall()]


def totals_metadata(found: list[Total]) -> dict:
    """{status: {rows, objects, bytes}}, and the same by area: for Dagster metadata."""
    by_status: dict[str, dict[str, int]] = {}
    by_area: dict[str, dict[str, int]] = {}
    for t in found:
        for bucket, name in ((by_status, t.status), (by_area, f"{t.area}/{t.status}")):
            cell = bucket.setdefault(name, {"rows": 0, "objects": 0, "bytes": 0})
            cell["rows"] += t.rows
            cell["objects"] += t.objects
            cell["bytes"] += t.bytes
    return {"by_status": by_status, "by_area": by_area}

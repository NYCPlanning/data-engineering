"""The DigitalOcean -> Azure migration's manifest: `do_azure_migration.items` in the version
catalog's database (DCPY_CATALOG_PG_URL; `de_apps` on Azure), one row per version folder (or
loose file) to copy, with its status: pending, copied, verified or failed.

Planning upserts rows (dcpy.gde.migrate_runs.plan): new ones are pending, existing ones keep
their status unless what DigitalOcean holds changed since. Copying reads a partition's rows and
marks each as it finishes. Progress is a query on the table (`totals`, the CLI's `show`).
Temporary, like the migration: its own schema, so dropping it is one statement.

Migrations are the numbered SQL files in ./migrate_manifest_migrations, applied by `migrate`,
as the catalog's are.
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

from dcpy.utils.logging import logger

PG_URL_ENV_VAR = "DCPY_CATALOG_PG_URL"
SCHEMA = "do_azure_migration"
MIGRATIONS_DIR = Path(__file__).parent / "migrate_manifest_migrations"
_MIGRATION_LOCK_ID = 4_172_635_101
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


def migration_files() -> list[Path]:
    return sorted(MIGRATIONS_DIR.glob("[0-9][0-9][0-9][0-9]_*.sql"))


def migrate(conn_url: str | None = None) -> list[str]:
    """Apply pending migrations in order, each in its own transaction, under an advisory lock.
    Returns the files applied."""
    applied: list[str] = []
    with connect(conn_url) as conn, conn.cursor() as cur:
        cur.execute("SELECT pg_advisory_lock(%s)", (_MIGRATION_LOCK_ID,))
        conn.commit()
        try:
            cur.execute("SELECT 1 FROM pg_namespace WHERE nspname = %s", (SCHEMA,))
            if cur.fetchone() is None:
                cur.execute(f"CREATE SCHEMA {SCHEMA}")
            cur.execute(
                f"""CREATE TABLE IF NOT EXISTS {SCHEMA}.schema_migrations (
                    version text PRIMARY KEY,
                    name text NOT NULL,
                    applied_at timestamptz NOT NULL DEFAULT now()
                )"""
            )
            conn.commit()
            cur.execute(f"SELECT version FROM {SCHEMA}.schema_migrations")
            done = {r[0] for r in cur.fetchall()}
            for path in migration_files():
                version = path.name.split("_", 1)[0]
                if version in done:
                    continue
                logger.info(f"Migration manifest: applying {path.name}")
                try:
                    cur.execute(path.read_text())
                    cur.execute(
                        f"INSERT INTO {SCHEMA}.schema_migrations (version, name) "
                        "VALUES (%s, %s)",
                        (version, path.name),
                    )
                    conn.commit()
                except Exception:
                    conn.rollback()
                    raise
                applied.append(path.name)
        finally:
            conn.rollback()
            cur.execute("SELECT pg_advisory_unlock(%s)", (_MIGRATION_LOCK_ID,))
            conn.commit()
    return applied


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
    reopened: int = 0  # copied or verified, changed at the source since: pending again
    unchanged: int = 0


def upsert(rows: Iterable[Row], conn_url: str | None = None) -> UpsertCounts:
    """Record planned rows. New rows are pending; an existing row keeps its status, unless its
    fingerprint changed (DigitalOcean holds something else now) and it isn't pending: then
    it's pending again, with a note in `error`."""
    rows = list(rows)
    counts = UpsertCounts()
    if not rows:
        return counts
    planned = ", ".join(_PLANNED)
    changed = (
        "i.fingerprint IS DISTINCT FROM EXCLUDED.fingerprint AND i.status <> 'pending'"
    )
    with connect(conn_url) as conn, conn, conn.cursor() as cur:
        cur.execute(
            f"SELECT area, source_bucket, source_prefix, status, fingerprint "
            f"FROM {SCHEMA}.items"
        )
        existing = {(a, b, p): (st, fp) for a, b, p, st, fp in cur.fetchall()}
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
                error = CASE WHEN {changed}
                    THEN 'changed at DigitalOcean since it was ' || i.status
                    ELSE i.error END""",
            [tuple(getattr(r, c) for c in _PLANNED) for r in rows],
            page_size=1000,
        )
    for r in rows:
        old = existing.get((r.area, r.source_bucket, r.source_prefix))
        if old is None:
            counts.added += 1
        elif old[1] != r.fingerprint and old[0] != "pending":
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
    where, params = ["true"], []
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


def keys(*, products: bool, conn_url: str | None = None) -> list[str]:
    """The partitions: distinct keys of product rows, or of recipe rows."""
    with connect(conn_url) as conn, conn, conn.cursor() as cur:
        cur.execute(
            f"SELECT DISTINCT key FROM {SCHEMA}.items WHERE "
            + ("area = %s" if products else "area <> %s")
            + " ORDER BY key",
            (PUBLISHING,),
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
    where, params = ["true"], []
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

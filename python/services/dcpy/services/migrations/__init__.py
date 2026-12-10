"""Reversible schema migrations for our apps' Postgres schemas, run with Alembic.

A migration set is one Postgres schema owned by one package: its revisions (hand-written
`upgrade()` / `downgrade()`), the env var holding its database URL, and the schema itself. Each
set keeps its own `alembic_version` table inside its schema and takes its own advisory lock, so
sets never see each other and nothing goes in `public`.

A package declares a set under the `dcpy.services.migration_sets` entry point group, named after
the set, pointing at a `MigrationSet`:

    [project.entry-points."dcpy.services.migration_sets"]
    catalog = "dcpy.services.catalog.migrations:MIGRATION_SET"

Running migrations needs Alembic, behind the `dcpy-services[migrations]` extra (apps/dagster
installs it). Declaring a set, or importing this module, doesn't: Alembic is imported only when
a migration runs. In Dagster, the `app_db_schemas` asset upgrades a set and the
`app_db_schemas_pending` sensor launches it for any set behind its head.

    python -m dcpy.services migrations upgrade             # every set whose URL is set
    python -m dcpy.services migrations downgrade --set catalog --to 0001
    python -m dcpy.services migrations current
    python -m dcpy.services migrations new --set catalog "add a column"
"""

import ast
import hashlib
import os
from dataclasses import dataclass
from importlib.metadata import entry_points
from pathlib import Path

from dcpy.utils.logging import logger

ENTRY_POINT_GROUP = "dcpy.services.migration_sets"
# env.py and the revision template, shared by every set. Sets ship only their revisions.
_ALEMBIC_DIR = Path(__file__).parent / "_alembic"
CONNECT_TIMEOUT_SECONDS = 10


@dataclass(frozen=True)
class MigrationSet:
    """One package's Postgres schema and the revisions that build it.

    `versions_dir` holds the revision files, `NNNN_<slug>.py`, revision ids `0001`, `0002`, ...
    `url_env_var` names the env var with the database's URL (postgresql://...).
    """

    name: str
    schema: str
    versions_dir: Path
    url_env_var: str

    @property
    def lock_id(self) -> int:
        """pg_advisory_lock key held while migrating this set, so concurrent runs queue."""
        digest = hashlib.sha256(f"{ENTRY_POINT_GROUP}:{self.name}".encode()).digest()
        return int.from_bytes(digest[:8], "big", signed=True)

    def url(self) -> str | None:
        """The set's database URL, read at call time. None when unset or empty."""
        return (os.environ.get(self.url_env_var) or "").strip() or None


class MigrationSetNotConfigured(RuntimeError):
    pass


def discover() -> dict[str, MigrationSet]:
    """Every set registered under the entry point group, by name, plus the catalog's own.

    The catalog's is listed here as well as by entry point because an editable install's entry
    points are fixed when it's installed: an image built before the group existed still finds it.
    """
    from dcpy.services.catalog.migrations import MIGRATION_SET as catalog_set

    sets: dict[str, MigrationSet] = {catalog_set.name: catalog_set}
    for ep in entry_points(group=ENTRY_POINT_GROUP):
        ms = ep.load()
        if not isinstance(ms, MigrationSet):
            raise TypeError(f"{ep.value} is a {type(ms).__name__}, not a MigrationSet")
        if ms.name != ep.name:
            raise ValueError(
                f"Entry point {ep.name!r} points at migration set {ms.name!r}: name them the same"
            )
        if sets.get(ms.name, ms) != ms:
            raise ValueError(f"Two migration sets named {ms.name!r}")
        sets[ms.name] = ms
    schemas = [ms.schema for ms in sets.values()]
    dupes = {s for s in schemas if schemas.count(s) > 1}
    if dupes:
        raise ValueError(f"Schemas claimed by more than one migration set: {dupes}")
    return sets


def get(name: str) -> MigrationSet:
    sets = discover()
    if name not in sets:
        raise KeyError(f"No migration set {name!r}. Known: {', '.join(sorted(sets))}")
    return sets[name]


def sqlalchemy_url(url: str) -> str:
    """A postgres URL as SQLAlchemy takes it, with the psycopg2 driver: postgres:// and
    postgresql:// both become postgresql+psycopg2://. Query args (sslmode=...) are kept."""
    from sqlalchemy.engine import make_url

    if url.startswith("postgres://"):
        url = "postgresql://" + url.removeprefix("postgres://")
    parsed = make_url(url)
    if parsed.get_backend_name() != "postgresql":
        raise ValueError(f"Not a postgres URL: {parsed.drivername}://...")
    return parsed.set(drivername="postgresql+psycopg2").render_as_string(
        hide_password=False
    )


def _resolve_url(ms: MigrationSet, url: str | None) -> str:
    url = url or ms.url()
    if not url:
        raise MigrationSetNotConfigured(
            f"Migration set {ms.name!r}: {ms.url_env_var} is not set"
        )
    return sqlalchemy_url(url)


def _require_alembic() -> None:
    try:
        import alembic  # noqa: F401
        import sqlalchemy  # noqa: F401
    except ImportError as e:
        raise ImportError(
            "Running migrations needs the dcpy-services[migrations] extra (Alembic)"
        ) from e


def _config(ms: MigrationSet, url: str | None = None):
    _require_alembic()
    from alembic.config import Config

    cfg = Config()
    # One version location, split on os.pathsep only: a path with a space stays whole.
    cfg.set_main_option("path_separator", "os")
    cfg.set_main_option("script_location", str(_ALEMBIC_DIR))
    cfg.set_main_option("version_locations", str(ms.versions_dir))
    cfg.set_main_option("file_template", "%%(rev)s_%%(slug)s")
    # Read by _alembic/env.py.
    cfg.attributes["migration_set"] = ms
    cfg.attributes["url"] = url
    return cfg


def script(ms: MigrationSet):
    from alembic.script import ScriptDirectory

    return ScriptDirectory.from_config(_config(ms))


def head(ms: MigrationSet) -> str | None:
    return script(ms).get_current_head()


def revisions(ms: MigrationSet) -> list:
    """The set's revisions, base first."""
    return list(reversed(list(script(ms).walk_revisions())))


def _engine(url: str):
    _require_alembic()
    from sqlalchemy import create_engine
    from sqlalchemy.pool import NullPool

    return create_engine(
        url,
        poolclass=NullPool,
        connect_args={"connect_timeout": CONNECT_TIMEOUT_SECONDS},
    )


def run(ms: MigrationSet, url: str, fn) -> None:
    """Called by _alembic/env.py: run `fn` (Alembic's migration step) holding the set's
    advisory lock, with the schema in place and the version table inside it.

    Needs no superuser: creates the schema only when it's missing (the database owner can), or
    uses one made for the role (CREATE SCHEMA <schema> AUTHORIZATION <role>). Never touches
    `public`. Downgrading to base leaves the schema and its empty version table.
    """
    from sqlalchemy import text

    engine = _engine(url)
    try:
        with engine.connect() as conn:
            conn.execute(text("SELECT pg_advisory_lock(:k)"), {"k": ms.lock_id})
            conn.commit()
            try:
                # Only when it's missing: CREATE SCHEMA IF NOT EXISTS still needs CREATE on the
                # database, which a role given a ready-made schema may not have.
                exists = conn.execute(
                    text("SELECT 1 FROM pg_namespace WHERE nspname = :s"),
                    {"s": ms.schema},
                ).scalar()
                if not exists:
                    conn.execute(text(f'CREATE SCHEMA "{ms.schema}"'))
                conn.commit()
                fn(conn)
            finally:
                conn.rollback()
                conn.execute(text("SELECT pg_advisory_unlock(:k)"), {"k": ms.lock_id})
                conn.commit()
    finally:
        engine.dispose()


def upgrade(ms: MigrationSet, to: str = "head", url: str | None = None) -> None:
    from alembic import command

    logger.info(f"Migrations: upgrading {ms.name} to {to}")
    command.upgrade(_config(ms, _resolve_url(ms, url)), to)


def downgrade(ms: MigrationSet, to: str, url: str | None = None) -> None:
    """Downgrade to revision `to` (`base` undoes every revision)."""
    from alembic import command

    if not to:
        raise ValueError("Name the revision to downgrade to (or `base`)")
    logger.info(f"Migrations: downgrading {ms.name} to {to}")
    command.downgrade(_config(ms, _resolve_url(ms, url)), to)


def current(ms: MigrationSet, url: str | None = None) -> str | None:
    """The revision the database is at; None if never migrated (or downgraded to base)."""
    from alembic.runtime.migration import MigrationContext

    engine = _engine(_resolve_url(ms, url))
    try:
        with engine.connect() as conn:
            ctx = MigrationContext.configure(
                conn, opts={"version_table_schema": ms.schema}
            )
            heads = ctx.get_current_heads()
    finally:
        engine.dispose()
    return heads[0] if heads else None


def upgrade_configured(sets: dict[str, MigrationSet] | None = None) -> list[str]:
    """Upgrade every set whose URL env var is set to head; skip the rest. Returns the sets
    upgraded. What containers run at start."""
    done = []
    for name, ms in sorted((sets or discover()).items()):
        if not ms.url():
            logger.info(f"Migrations: {name}: {ms.url_env_var} not set, skipping")
            continue
        upgrade(ms)
        done.append(name)
    return done


def new_revision(ms: MigrationSet, message: str) -> Path:
    """Write the next revision file (`NNNN_<slug>.py`) for the set, to fill in by hand."""
    from alembic import command

    existing = [r.revision for r in revisions(ms)]
    bad = [r for r in existing if not r.isdigit()]
    if bad:
        raise ValueError(f"Revision ids should be numbers: {bad}")
    rev_id = f"{max((int(r) for r in existing), default=0) + 1:04d}"
    ms.versions_dir.mkdir(parents=True, exist_ok=True)
    result = command.revision(_config(ms), message=message, rev_id=rev_id)
    return Path(result.path)  # type: ignore[union-attr]


def empty_downgrades(ms: MigrationSet) -> list[str]:
    """Revision files whose downgrade() does nothing (only `pass`, `...` or a docstring).
    Every revision must be reversible."""

    def is_noop(stmt: ast.stmt) -> bool:
        return isinstance(stmt, ast.Pass) or (
            isinstance(stmt, ast.Expr) and isinstance(stmt.value, ast.Constant)
        )

    bad = []
    for path in sorted(ms.versions_dir.glob("*.py")):
        tree = ast.parse(path.read_text())
        fns = [
            n
            for n in tree.body
            if isinstance(n, ast.FunctionDef) and n.name == "downgrade"
        ]
        if not fns or all(is_noop(s) for s in fns[0].body):
            bad.append(path.name)
    return bad

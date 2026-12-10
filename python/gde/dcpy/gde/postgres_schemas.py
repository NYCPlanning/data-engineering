"""The Postgres build engine's databases and schemas, kept in sync: approved build databases
created when missing, stale schemas dropped. Dagster's `postgres_schemas` asset runs `sync`
daily; `dcpy postgres-schemas sync` runs it by hand.

- postgres_schemas.yml lists the build databases we expect, one per product that builds on
  Postgres; each is created, with PostGIS, when it's missing. It's also where a product's
  build database is decided: Dagster's build job sets BUILD_ENGINE_DB from it
  (`build_database`), so the runner sets no BUILD_ENGINE_DB of its own.
- Schemas are pruned there and in the cluster's other build databases
  (dcpy.lifecycle.stores.connectors.BUILD_DBS) that exist, except `PRESERVED_DATABASES`.
- A build's own schema, `<product>_<build id>` (run.PlannedBuild.schema_name, e.g.
  `template_20261205t1432_24q3`), and its tests schema are dropped when the build is gone from
  the builds store and it's older than `grace`: a build's schema exists before its upload.
- Every other schema is a branch's, as admin/ops/clean_build_artifacts.py has it: dropped when
  no branch of this repo (nor `nightly_qa`) has its name. Only with the full branch list from
  GitHub (GHP_TOKEN); without one, they're all kept.
- Postgres' own schemas, `public`, and schemas holding an extension are never dropped.
"""

import os
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from functools import cached_property
from pathlib import Path

import typer
import yaml
from pydantic import BaseModel, model_validator
from sqlalchemy import create_engine, text

from dcpy.configuration import PRODUCTS_DIR
from dcpy.lifecycle import products
from dcpy.lifecycle.builds import metadata
from dcpy.lifecycle.builds.models import Recipe
from dcpy.lifecycle.stores.models import BUILD_TIMESTAMP_FORMAT
from dcpy.utils import postgres
from dcpy.utils.logging import logger

EXPECTED_FILE = Path(__file__).parent / "postgres_schemas.yml"


class ExpectedDatabase(BaseModel, extra="forbid"):
    name: str
    product: str
    evidence: str = ""


class Expected(BaseModel, extra="forbid"):
    databases: list[ExpectedDatabase]

    @model_validator(mode="after")
    def _unique(self):
        names = [d.name for d in self.databases]
        if len(names) != len(set(names)):
            raise ValueError(f"Databases listed twice: {names}")
        return self


def expected(path: Path = EXPECTED_FILE) -> Expected:
    """The databases we expect (postgres_schemas.yml)."""
    return Expected.model_validate(yaml.safe_load(path.read_text()))


# Nothing is dropped from these (e.g. a product in active development).
PRESERVED_DATABASES = {"db-cscl"}
BUILD_REPO = "data-engineering"
# Branch-named schemas kept without a branch.
PROTECTED_BRANCH_SCHEMAS = {"nightly_qa"}
# The database to connect to for creating others.
MAINTENANCE_DB = "postgres"
DEFAULT_GRACE = timedelta(days=7)
TESTS_SUFFIX = metadata.tests_schema_name("")


@dataclass(frozen=True)
class Drop:
    schema: str
    reason: str


### A product's build database
BUILD_ENGINE_DB = "BUILD_ENGINE_DB"
PROFILES_FILE = "profiles.yml"


class BuildDatabaseError(ValueError):
    pass


def targets_postgres(product_folder: Path) -> bool:
    """Whether the product's dbt profile (profiles.yml) has a Postgres output."""
    profile = product_folder / PROFILES_FILE
    if not profile.is_file():
        return False
    profiles = yaml.safe_load(profile.read_text()) or {}
    return any(
        isinstance(output, dict) and output.get("type") == "postgres"
        for name, target in profiles.items()
        if name != "config" and isinstance(target, dict)
        for output in (target.get("outputs") or {}).values()
    )


def build_database(
    product: str,
    *,
    products_dir: Path = PRODUCTS_DIR,
    expected_file: Path = EXPECTED_FILE,
) -> str | None:
    """The build database of `product` (its folder under products/), from postgres_schemas.yml.
    None for a product that doesn't build on Postgres. Raises BuildDatabaseError when its dbt
    profile targets Postgres but the yml doesn't list it."""
    for database in expected(expected_file).databases:
        if database.product == product:
            return database.name
    if targets_postgres(Path(products_dir) / product):
        raise BuildDatabaseError(
            f"{product}'s {PROFILES_FILE} targets Postgres, but {EXPECTED_FILE.name} "
            f"(dcpy.gde) lists no build database for it. Add one there."
        )
    return None


def check_recipe_env(recipe: Recipe, database: str | None) -> None:
    """Raises BuildDatabaseError when the recipe's env (its own, a stage's or a command's)
    sets BUILD_ENGINE_DB to anything but `database`: postgres_schemas.yml decides it, and
    builds apply the recipe's env after their caller's."""
    envs = {
        "env": recipe.env,
        **{
            f"stage_config.{key}.env": stage.env
            for key, stage in recipe.stage_config.items()
        },
        **{
            f"stage_config.{key}.commands.{command.name}.env": command.env
            for key, stage in recipe.stage_config.items()
            for command in stage.commands
        },
    }
    conflicts = {
        where: env[BUILD_ENGINE_DB]
        for where, env in envs.items()
        if BUILD_ENGINE_DB in env and env[BUILD_ENGINE_DB] != database
    }
    if conflicts:
        raise BuildDatabaseError(
            f"{recipe.product}'s recipe sets {BUILD_ENGINE_DB} ({conflicts}), but its build "
            f"database is {database!r}, from {EXPECTED_FILE.name} (dcpy.gde). Remove it "
            "from the recipe."
        )


### Which schemas are stale
def build_schema_name(product: str, build_id: str) -> str:
    """A build's schema, as run.PlannedBuild.schema_name names it."""
    return metadata.schema_name(f"{product}_{build_id}")


def _build_schema(schema: str, prefixes: Iterable[str]) -> tuple[str, datetime] | None:
    """(prefix, start time) if `schema` is a build's, for one of the product prefixes
    (metadata.schema_name of the product). The longest prefix wins."""
    for prefix in sorted(prefixes, key=len, reverse=True):
        rest = schema.removeprefix(prefix + "_")
        if rest == schema:
            continue
        timestamp, _, version = rest.partition("_")
        if not version:
            continue
        try:
            return prefix, datetime.strptime(timestamp.upper(), BUILD_TIMESTAMP_FORMAT)
        except ValueError:
            continue
    return None


def stale_build_schemas(
    schemas: Iterable[str],
    *,
    builds: Mapping[str, Iterable[str] | None],
    now: datetime,
    grace: timedelta = DEFAULT_GRACE,
) -> tuple[list[Drop], list[str]]:
    """The builds' schemas to drop, and the schemas that aren't a build's.

    builds: each product -> its build ids in the builds store, or None when they couldn't be
      listed (its schemas are then kept).
    """
    prefixes = {metadata.schema_name(p): p for p in builds}
    live = {
        build_schema_name(product, build_id)
        for product, ids in builds.items()
        for build_id in ids or []
    }
    drops, others = [], []
    for schema in sorted(schemas):
        base = schema.removesuffix(TESTS_SUFFIX)
        found = _build_schema(base, prefixes)
        if not found:
            others.append(schema)
            continue
        prefix, started = found
        if builds[prefixes[prefix]] is None or base in live:
            continue
        if now - started < grace:
            continue
        drops.append(Drop(schema, "its build is gone from the builds store"))
    return drops, others


def branch_drops(schemas: Iterable[str], branches: list[str] | None) -> list[Drop]:
    """Branch-named schemas (and their tests schemas) without a branch. None or no branches:
    nothing, rather than everything."""
    if not branches:
        return []
    active = {metadata.schema_name(b) for b in branches} | PROTECTED_BRANCH_SCHEMAS
    return [
        Drop(schema, "no branch of that name")
        for schema in sorted(schemas)
        if schema.removesuffix(TESTS_SUFFIX) not in active
    ]


### Products, builds and branches
def product_names(products_dir: Path = PRODUCTS_DIR) -> list[str]:
    """Each buildable product's recipe `product`, which its builds' schemas are named after."""
    names = []
    for product in products.buildable(products_dir):
        assert product.folder
        try:
            recipe = yaml.safe_load((product.folder / products.RECIPE_FILE).read_text())
            names.append(recipe.get("product") or product.name)
        except Exception as e:
            logger.warning(f"Skipping {product.name}: can't read its recipe: {e}")
    return sorted(names)


def existing_builds(product_names: Iterable[str]) -> dict[str, list[str] | None]:
    """Each product's build ids in the builds store; None where listing failed."""
    from dcpy.lifecycle.builds.artifacts import builds as build_artifacts

    found: dict[str, list[str] | None] = {}
    for product in product_names:
        try:
            found[product] = build_artifacts.list_builds(product)
        except Exception as e:
            logger.warning(f"Keeping {product}'s build schemas: can't list builds: {e}")
            found[product] = None
    return found


def repo_branches() -> list[str] | None:
    """Every branch of this repo, or None without GHP_TOKEN or when GitHub can't be read."""
    from dcpy.utils.git import github

    if not os.environ.get("GHP_TOKEN"):
        logger.info("GHP_TOKEN isn't set: keeping every branch-named schema")
        return None
    try:
        branches = github.list_all_branches(BUILD_REPO)
    except Exception as e:
        logger.warning(f"Keeping every branch-named schema: can't list branches: {e}")
        return None
    if not branches:
        logger.warning("GitHub listed no branches: keeping every branch-named schema")
        return None
    return branches


### The build engine
def _quote(identifier: str) -> str:
    return '"' + identifier.replace('"', '""') + '"'


class BuildEngine:
    """The Postgres server at BUILD_ENGINE_SERVER."""

    def __init__(
        self, server_url: str | None = None, expected_file: Path = EXPECTED_FILE
    ):
        self.server_url = server_url or os.environ["BUILD_ENGINE_SERVER"]
        self.expected = expected(expected_file)

    def _engine(self, database: str):
        # generate_engine_uri carries PGOPTIONS, e.g. to write to a cluster gone read-only.
        return create_engine(
            postgres.generate_engine_uri(self.server_url, database),
            isolation_level="AUTOCOMMIT",
        )

    def existing(self) -> set[str]:
        with self._engine(MAINTENANCE_DB).connect() as conn:
            return {r[0] for r in conn.execute(text("SELECT datname FROM pg_database"))}

    def kept_up(self) -> list[str]:
        """The databases that should exist."""
        return sorted(d.name for d in self.expected.databases)

    def ensure(self, *, dry_run: bool) -> list[str]:
        """Create the kept-up databases that are missing, with PostGIS. Returns them (the
        ones it would create, in a dry run)."""
        existing = self.existing()
        missing = [db for db in self.kept_up() if db not in existing]
        for database in missing:
            if dry_run:
                logger.info(f"[dry run] Would create build database {database}")
                continue
            logger.warning(f"Creating build database {database}")
            with self._engine(MAINTENANCE_DB).connect() as conn:
                conn.execute(text(f"CREATE DATABASE {_quote(database)}"))
            with self._engine(database).connect() as conn:
                conn.execute(text("CREATE EXTENSION IF NOT EXISTS postgis"))
        return missing

    def pruned(self) -> list[str]:
        """The existing databases schemas are dropped from: the kept-up ones and the cluster's
        legacy build databases (the db-* ones products' .envrc still name)."""
        from dcpy.lifecycle.stores.connectors import BUILD_DBS

        candidates = {*self.kept_up(), *BUILD_DBS} - PRESERVED_DATABASES
        return sorted(candidates & self.existing())

    def schemas(self, database: str) -> list[str]:
        """The database's schemas the connected role can see (information_schema, as
        PostgresClient.get_build_schemas), less Postgres' own, `public`, and extensions'."""
        with self._engine(database).connect() as conn:
            names = [
                r[0]
                for r in conn.execute(
                    text("SELECT schema_name FROM information_schema.schemata")
                )
            ]
            extensions = {
                r[0]
                for r in conn.execute(
                    text("SELECT extnamespace::regnamespace::text FROM pg_extension")
                )
            }
        protected = extensions | {
            postgres.DEFAULT_POSTGRES_SCHEMA,
            *postgres.PROTECTED_POSTGRES_SCHEMAS,
        }
        return [s for s in names if s not in protected and not s.startswith("pg_")]

    def drop(self, database: str, schema: str) -> None:
        with self._engine(database).connect() as conn:
            conn.execute(text(f"DROP SCHEMA IF EXISTS {_quote(schema)} CASCADE"))

    @cached_property
    def branches(self) -> list[str] | None:
        return repo_branches()


### Sync
@dataclass
class SyncResult:
    dry_run: bool
    created: list[str] = field(default_factory=list)
    # database -> dropped schemas (in a dry run, the ones it would drop)
    dropped: dict[str, list[Drop]] = field(default_factory=dict)
    # database -> schemas that failed to drop
    failed: dict[str, list[str]] = field(default_factory=dict)


def sync(
    *,
    dry_run: bool = False,
    grace: timedelta = DEFAULT_GRACE,
    products_dir: Path = PRODUCTS_DIR,
    now: datetime | None = None,
    engine: BuildEngine | None = None,
) -> SyncResult:
    """Create the missing kept-up databases, then drop stale schemas: builds' and branches'.
    Logs every drop with its reason."""
    engine = engine or BuildEngine()
    now = now or datetime.now()
    result = SyncResult(dry_run=dry_run, created=engine.ensure(dry_run=dry_run))
    builds = existing_builds(product_names(products_dir))
    for database in engine.pruned():
        schemas = engine.schemas(database)
        drops, others = stale_build_schemas(
            schemas, builds=builds, now=now, grace=grace
        )
        drops += branch_drops(others, engine.branches)
        for drop in drops:
            if dry_run:
                logger.info(
                    f"[dry run] Would drop {database}.{drop.schema}: {drop.reason}"
                )
            else:
                logger.warning(f"Dropping {database}.{drop.schema}: {drop.reason}")
                try:
                    engine.drop(database, drop.schema)
                except Exception as e:
                    logger.error(f"Couldn't drop {database}.{drop.schema}: {e}")
                    result.failed.setdefault(database, []).append(drop.schema)
                    continue
            result.dropped.setdefault(database, []).append(drop)
        logger.info(f"{database}: {len(drops)} of {len(schemas)} schemas stale")
    return result


app = typer.Typer(add_completion=False)


@app.command("sync")
def _cli_sync(
    dry_run: bool = typer.Option(False, "--dry-run", help="Only log what would change"),
    grace_days: int = typer.Option(DEFAULT_GRACE.days, "--grace-days"),
):
    """Create missing build databases and drop stale schemas."""
    result = sync(dry_run=dry_run, grace=timedelta(days=grace_days))
    if result.failed:
        raise typer.Exit(1)

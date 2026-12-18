"""dcpy.gde.postgres_schemas: which schemas are stale, the approved databases, and sync. Its
database calls are covered by the stack test (apps/stack/tests/test_postgres_schemas.py)."""

from datetime import datetime, timedelta
from pathlib import Path

import pytest

from dcpy.configuration import PRODUCTS_DIR
from dcpy.gde import postgres_schemas
from dcpy.gde.postgres_schemas import BuildEngine
from dcpy.lifecycle.builds.models import Recipe
from dcpy.lifecycle.builds.run import PlannedBuild

NOW = datetime(2026, 12, 9, 12, 0)
OLD = "20260801T0900-24Q3"  # well past the grace period
RECENT = "20261208T0900-24Q3"  # inside it


def _stale(schemas, builds=None, **kwargs) -> tuple[list[str], list[str]]:
    drops, others = postgres_schemas.stale_build_schemas(
        schemas,
        builds={"template": []} if builds is None else builds,
        now=NOW,
        **kwargs,
    )
    return [d.schema for d in drops], others


def _branch_drops(schemas, branches) -> list[str]:
    return [d.schema for d in postgres_schemas.branch_drops(schemas, branches)]


### Builds' schemas
def test_build_schema_name_matches_planned_build():
    planned = PlannedBuild(
        product="db-ceqr",
        build_id="20261205T1432-26v1",
        version="26v1",
        lock_path="x",
        product_path="y",
    )
    assert (
        postgres_schemas.build_schema_name("db-ceqr", planned.build_id)
        == planned.schema_name
    )


def test_keeps_a_live_patch_builds_schema():
    patch = "20260802T0900-26v3.1"
    schema = postgres_schemas.build_schema_name("template", patch)
    assert schema == "template_20260802t0900_26v3_1"
    assert _stale([schema], builds={"template": [patch]}) == ([], [])
    assert _stale([schema]) == ([schema], [])


def test_drops_build_schemas_whose_build_is_gone():
    live = "20260802T0900-24Q3"
    stale = postgres_schemas.build_schema_name("template", OLD)
    kept = postgres_schemas.build_schema_name("template", live)
    schemas = [stale, stale + "__tests", kept, kept + "__tests"]
    assert _stale(schemas, builds={"template": [live]}) == (
        [stale, stale + "__tests"],
        [],
    )


def test_keeps_recent_build_schemas_without_a_build():
    """A build's schema exists before its upload."""
    schema = postgres_schemas.build_schema_name("template", RECENT)
    assert _stale([schema]) == ([], [])
    assert _stale([schema], grace=timedelta(0)) == ([schema], [])


def test_keeps_build_schemas_when_builds_cant_be_listed():
    schema = postgres_schemas.build_schema_name("template", OLD)
    assert _stale([schema], builds={"template": None}) == ([], [])


def test_product_names_with_dashes_and_underscores():
    builds: dict = {"db-ceqr": [], "green_fast_track": [], "green": []}
    schemas = [
        postgres_schemas.build_schema_name("db-ceqr", OLD),
        postgres_schemas.build_schema_name("green_fast_track", OLD),
    ]
    assert _stale(schemas, builds=builds) == (sorted(schemas), [])
    # The longest product prefix wins: green_fast_track's live build isn't read as green's.
    builds["green_fast_track"] = [OLD]
    assert _stale(schemas, builds=builds) == ([schemas[0]], [])


@pytest.mark.parametrize(
    "schema",
    [
        "main",
        "template",
        "template_main",
        "template_2026_x",
        postgres_schemas.build_schema_name("retired", OLD),
    ],
)
def test_other_schemas_arent_builds(schema):
    assert _stale([schema]) == ([], [schema])


def test_product_names(tmp_path):
    for name, recipe in {"a": "product: a\n", "b": "product: db-b\n"}.items():
        (tmp_path / name).mkdir()
        (tmp_path / name / "recipe.yml").write_text(recipe)
    (tmp_path / "no_recipe").mkdir()
    assert postgres_schemas.product_names(tmp_path) == ["a", "db-b"]


### Branches' schemas
def test_branch_schemas_dropped_without_a_branch():
    schemas = [
        "ar_live_branch",
        "ar_live_branch__tests",
        "ar_gone",
        "ar_gone__tests",
        "nightly_qa",
        "nightly_qa__tests",
        "main",
    ]
    assert _branch_drops(schemas, ["main", "AR-live-branch"]) == [
        "ar_gone",
        "ar_gone__tests",
    ]


@pytest.mark.parametrize("branches", [None, []])
def test_branch_schemas_kept_without_a_branch_list(branches):
    """An empty listing is treated as no listing, not as "no branches"."""
    assert _branch_drops(["ar_some_branch", "stack"], branches) == []


def test_repo_branches_needs_a_token(monkeypatch):
    monkeypatch.delenv("GHP_TOKEN", raising=False)
    assert postgres_schemas.repo_branches() is None


def test_repo_branches_kept_on_error(monkeypatch):
    from dcpy.utils.git import github

    monkeypatch.setenv("GHP_TOKEN", "x")

    def fail(repo):
        raise RuntimeError("down")

    monkeypatch.setattr(github, "list_all_branches", fail)
    assert postgres_schemas.repo_branches() is None


### Databases
def test_databases(monkeypatch):
    engine = BuildEngine(server_url="postgresql://u:p@h:5432")
    existing = {"postgres", "pluto", "db-pluto", "db-cscl", "db-checkbook", "other"}
    monkeypatch.setattr(engine, "existing", lambda: existing)
    # The runner's BUILD_ENGINE_DB, if it had one, isn't kept up: only the yml's are.
    monkeypatch.setenv("BUILD_ENGINE_DB", "de_build")
    kept_up = engine.kept_up()
    assert {"pluto", "ztl", "kpdb", "devdb"} <= set(kept_up)
    assert "de_build" not in kept_up
    # The legacy db-* databases are never created.
    assert not [db for db in kept_up if db.startswith("db-")]
    # Pruned: existing ones only, the expected and the legacy build databases, never a
    # preserved one, nor one that's neither.
    assert engine.pruned() == ["db-checkbook", "db-pluto", "pluto"]
    # A dry run creates nothing and makes no connection.
    missing = engine.ensure(dry_run=True)
    assert "ztl" in missing and "pluto" not in missing and "db-pluto" not in missing


def test_expected_file_validates(tmp_path):
    assert postgres_schemas.expected().databases
    twice = tmp_path / "twice.yml"
    twice.write_text(
        "databases:\n  - {name: a, product: a}\n  - {name: a, product: b}\n"
    )
    with pytest.raises(ValueError, match="listed twice"):
        postgres_schemas.expected(twice)
    unknown = tmp_path / "unknown.yml"
    unknown.write_text("databases:\n  - {name: a, product: a, typo: x}\n")
    with pytest.raises(ValueError):
        postgres_schemas.expected(unknown)


def test_expected_products_build_on_postgres():
    """Every listed product exists, its dbt profile targets Postgres (or it has none), and its
    .envrc names the same database with the old `db-` prefix, or without one (kpdb)."""
    for database in postgres_schemas.expected().databases:
        folder = Path(PRODUCTS_DIR) / database.product
        assert (folder / "recipe.yml").is_file(), database.product
        profile = folder / "profiles.yml"
        if profile.is_file():
            assert "type: postgres" in profile.read_text(), database.product
        envrc = (folder / ".envrc").read_text()
        assert any(
            f"BUILD_ENGINE_DB={prefix}{database.name}\n" in envrc
            for prefix in ("db-", "")
        ), database.product


### A product's build database
def test_build_database_from_the_yml():
    # by the product's folder, not its recipe's `product`
    assert postgres_schemas.build_database("developments") == "devdb"
    assert postgres_schemas.build_database("knownprojects") == "kpdb"
    assert postgres_schemas.build_database("template") == "template"
    # DuckDB, and neither
    assert postgres_schemas.build_database("cscl") is None
    assert postgres_schemas.build_database("edde") is None


def _profile(folder: Path, kind: str) -> None:
    folder.mkdir(parents=True)
    (folder / "profiles.yml").write_text(
        f"config:\n  fail-fast: true\nprofile:\n  target: dev\n  outputs:\n"
        f"    dev:\n      type: {kind}\n      dbname: \"{{{{ env_var('BUILD_ENGINE_DB') }}}}\"\n"
    )


def test_build_database_unlisted_postgres_product(tmp_path):
    _profile(tmp_path / "newdb", "postgres")
    _profile(tmp_path / "ducky", "duckdb")
    with pytest.raises(
        postgres_schemas.BuildDatabaseError, match="postgres_schemas.yml"
    ):
        postgres_schemas.build_database("newdb", products_dir=tmp_path)
    assert postgres_schemas.build_database("ducky", products_dir=tmp_path) is None
    # no profile at all
    assert postgres_schemas.build_database("nothing", products_dir=tmp_path) is None


def test_every_postgres_profile_has_a_build_database():
    """A product whose dbt profile targets Postgres has a database in postgres_schemas.yml, so
    Dagster can build it."""
    on_postgres = sorted(
        p.parent.name
        for p in Path(PRODUCTS_DIR).glob("*/profiles.yml")
        if postgres_schemas.targets_postgres(p.parent)
    )
    assert on_postgres, "no products found"
    listed = {d.product for d in postgres_schemas.expected().databases}
    assert [p for p in on_postgres if p not in listed] == []


def _recipe(env=None, stage_env=None, command_env=None) -> Recipe:
    return Recipe.model_validate(
        {
            "name": "t",
            "product": "template",
            "inputs": {},
            "env": env or {},
            "stage_config": {
                "builds.build": {
                    "env": stage_env or {},
                    "commands": [
                        {"name": "c", "run": "true", "env": command_env or {}}
                    ],
                }
            },
        }
    )


def test_check_recipe_env():
    db = "BUILD_ENGINE_DB"
    postgres_schemas.check_recipe_env(_recipe(env={"VERSION": "1"}), "template")
    # the same database is no conflict
    postgres_schemas.check_recipe_env(_recipe(env={db: "template"}), "template")
    for recipe in (
        _recipe(env={db: "db-template"}),
        _recipe(stage_env={db: "db-template"}),
        _recipe(command_env={db: "db-template"}),
    ):
        with pytest.raises(postgres_schemas.BuildDatabaseError, match="db-template"):
            postgres_schemas.check_recipe_env(recipe, "template")
    # a product not on Postgres has no database for a recipe to name
    with pytest.raises(postgres_schemas.BuildDatabaseError):
        postgres_schemas.check_recipe_env(_recipe(env={db: "x"}), None)


### Sync
class FakeEngine(BuildEngine):
    def __init__(self, schemas: dict[str, list[str]], missing: list[str], branches):
        self._schemas = schemas
        self.missing = missing
        self.__dict__["branches"] = branches  # the cached property's slot
        self.dropped: list[tuple[str, str]] = []

    def ensure(self, *, dry_run: bool) -> list[str]:
        return self.missing

    def pruned(self) -> list[str]:
        return sorted(self._schemas)

    def schemas(self, database: str) -> list[str]:
        return self._schemas[database]

    def drop(self, database: str, schema: str) -> None:
        if schema == "undroppable":
            raise RuntimeError("no")
        self.dropped.append((database, schema))


@pytest.fixture
def products_dir(tmp_path, monkeypatch):
    (tmp_path / "template").mkdir()
    (tmp_path / "template" / "recipe.yml").write_text("product: template\n")
    monkeypatch.setattr(
        postgres_schemas, "existing_builds", lambda ps: {p: [] for p in ps}
    )
    return tmp_path


@pytest.mark.parametrize("dry_run", [True, False])
def test_sync(products_dir, dry_run):
    stale = postgres_schemas.build_schema_name("template", OLD)
    engine = FakeEngine(
        {"db": [stale, "gone_branch", "main"]}, missing=["db"], branches=["main"]
    )
    result = postgres_schemas.sync(
        dry_run=dry_run, products_dir=products_dir, now=NOW, engine=engine
    )
    assert result.created == ["db"]
    assert [d.schema for d in result.dropped["db"]] == [stale, "gone_branch"]
    assert engine.dropped == ([] if dry_run else [("db", stale), ("db", "gone_branch")])


def test_sync_reports_failed_drops(products_dir):
    engine = FakeEngine({"db": ["gone", "undroppable"]}, missing=[], branches=["main"])
    result = postgres_schemas.sync(products_dir=products_dir, now=NOW, engine=engine)
    assert result.failed == {"db": ["undroppable"]}
    assert [d.schema for d in result.dropped["db"]] == ["gone"]

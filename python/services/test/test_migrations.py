"""dcpy.services.migrations without a database: discovery, URLs, and every set's revisions."""

import subprocess
import sys
import tomllib
from pathlib import Path

import pytest

from dcpy.services import migrations
from dcpy.services.catalog.migrations import MIGRATION_SET as CATALOG

REPO_ROOT = Path(__file__).resolve().parents[3]
SETS = migrations.discover()


def test_discovers_catalog():
    assert SETS["catalog"] == CATALOG
    assert CATALOG.schema == "catalog"
    assert CATALOG.url_env_var == "DCPY_CATALOG_PG_URL"
    assert CATALOG.versions_dir.is_dir()


def test_discover_checks_entry_points(monkeypatch):
    class EP:
        def __init__(self, name, value):
            self.name, self.value, self._value = name, "x:y", value

        def load(self):
            return self._value

    other = migrations.MigrationSet("other", "other", Path("."), "OTHER_URL")
    clash = migrations.MigrationSet("clash", "catalog", Path("."), "OTHER_URL")
    cases = [
        ([EP("other", other)], None),
        ([EP("misnamed", other)], "name them the same"),
        ([EP("other", "not a set")], "not a MigrationSet"),
        ([EP("clash", clash)], "more than one migration set"),
    ]
    for eps, error in cases:
        monkeypatch.setattr(migrations, "entry_points", lambda group, eps=eps: eps)
        if error is None:
            assert sorted(migrations.discover()) == ["catalog", "other"]
        else:
            with pytest.raises((TypeError, ValueError), match=error):
                migrations.discover()


def test_get_unknown():
    with pytest.raises(KeyError, match="catalog"):
        migrations.get("nope")


def test_lock_ids_are_stable_and_distinct():
    a = migrations.MigrationSet("a", "a", Path("."), "A")
    assert a.lock_id == migrations.MigrationSet("a", "x", Path("y"), "B").lock_id
    assert a.lock_id != CATALOG.lock_id
    assert -(2**63) <= a.lock_id < 2**63


@pytest.mark.parametrize(
    "url, expected",
    [
        ("postgresql://u:p@h:5432/db", "postgresql+psycopg2://u:p@h:5432/db"),
        ("postgres://u:p@h/db", "postgresql+psycopg2://u:p@h/db"),
        (
            "postgresql://de_apps:p%40ss@h:5432/de_apps?sslmode=require",
            "postgresql+psycopg2://de_apps:p%40ss@h:5432/de_apps?sslmode=require",
        ),
        ("postgresql+psycopg2://u@h/db", "postgresql+psycopg2://u@h/db"),
    ],
)
def test_sqlalchemy_url(url, expected):
    assert migrations.sqlalchemy_url(url) == expected


def test_sqlalchemy_url_refuses_other_databases():
    with pytest.raises(ValueError, match="Not a postgres URL"):
        migrations.sqlalchemy_url("mysql://u@h/db")


def test_url_from_env(monkeypatch):
    monkeypatch.delenv(CATALOG.url_env_var, raising=False)
    assert CATALOG.url() is None
    with pytest.raises(migrations.MigrationSetNotConfigured):
        migrations.upgrade(CATALOG)
    monkeypatch.setenv(CATALOG.url_env_var, " ")
    assert CATALOG.url() is None
    assert migrations.upgrade_configured() == []
    monkeypatch.setenv(CATALOG.url_env_var, "postgresql://u@h/db")
    assert CATALOG.url() == "postgresql://u@h/db"


@pytest.mark.parametrize("name", sorted(SETS))
def test_revisions_are_a_numbered_line(name):
    ms = SETS[name]
    revs = migrations.revisions(ms)
    assert revs, f"{name} has no revisions"
    assert [r.revision for r in revs] == [f"{i:04d}" for i in range(1, len(revs) + 1)]
    assert [r.down_revision for r in revs] == [None] + [r.revision for r in revs[:-1]]
    assert migrations.head(ms) == revs[-1].revision
    files = sorted(p.name for p in ms.versions_dir.glob("*.py"))
    assert [f.split("_", 1)[0] for f in files] == [r.revision for r in revs]


@pytest.mark.parametrize("name", sorted(SETS))
def test_every_revision_has_a_downgrade(name):
    assert migrations.empty_downgrades(SETS[name]) == []


def test_empty_downgrades_finds_noops(tmp_path):
    (tmp_path / "0001_a.py").write_text(
        "def upgrade():\n    x()\n\ndef downgrade():\n    y()\n"
    )
    (tmp_path / "0002_b.py").write_text('def downgrade():\n    """doc"""\n    pass\n')
    (tmp_path / "0003_c.py").write_text("def upgrade():\n    x()\n")
    ms = migrations.MigrationSet("t", "t", tmp_path, "T")
    assert migrations.empty_downgrades(ms) == ["0002_b.py", "0003_c.py"]


def test_new_revision(tmp_path):
    versions = tmp_path / "versions"
    ms = migrations.MigrationSet("t", "t", versions, "T")
    first = migrations.new_revision(ms, "make a table")
    second = migrations.new_revision(ms, "add a column")
    assert (first.name, second.name) == ("0001_make_a_table.py", "0002_add_a_column.py")
    assert "down_revision = '0001'" in second.read_text()
    # The template's bodies are empty: CI fails it until downgrade() is written.
    assert migrations.empty_downgrades(ms) == [first.name, second.name]


def test_catalog_imports_without_alembic():
    """Readers of the catalog (the QA app) don't install the migrations extra."""
    code = (
        "import sys, dcpy.services.catalog, dcpy.services.migrations, "
        "dcpy.services.catalog.migrations, dcpy.services._cli; "
        "print(sorted(m for m in sys.modules if m.split('.')[0] in ('alembic', 'sqlalchemy')))"
    )
    out = subprocess.run(
        [sys.executable, "-c", code], capture_output=True, text=True, check=True
    ).stdout
    assert out.strip().splitlines()[-1] == "[]"


def _requires(lock: dict, name: str, extras: frozenset = frozenset()) -> set[str]:
    """Every package `name` (with `extras`) pulls in, per uv.lock."""
    packages = {p["name"]: p for p in lock["package"]}
    seen: set[tuple[str, frozenset]] = set()
    todo = [(name, extras)]
    while todo:
        pkg, ex = todo.pop()
        if (pkg, ex) in seen:
            continue
        seen.add((pkg, ex))
        entry = packages[pkg]
        deps = list(entry.get("dependencies", []))
        for e in ex:
            deps += entry.get("optional-dependencies", {}).get(e, [])
        todo += [(d["name"], frozenset(d.get("extra", []))) for d in deps]
    return {pkg for pkg, _ in seen}


def test_only_dagster_installs_alembic():
    lock = tomllib.loads((REPO_ROOT / "uv.lock").read_text())
    assert "alembic" not in _requires(lock, "dcpy-app-qa")
    assert "alembic" not in _requires(lock, "dcpy-services")
    assert "alembic" in _requires(lock, "dcpy-services", frozenset({"migrations"}))
    assert "alembic" in _requires(lock, "dcpy-app-dagster")

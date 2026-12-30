import pytest

from dcpy.lifecycle.builds import engine
from dcpy.lifecycle.builds.models import Recipe


def _recipe(*destinations, version="24Q1") -> Recipe:
    return Recipe.model_validate(
        {
            "name": "t",
            "product": "t",
            "version": version,
            "inputs": {
                "datasets": [
                    {"name": f"d{i}", "destination": d}
                    for i, d in enumerate(destinations)
                ]
            },
        }
    )


@pytest.mark.parametrize(
    "destinations, has_duckdb, is_duckdb",
    [
        (["duckdb"], True, True),
        (["duckdb", "duckdb"], True, True),
        (["postgres"], False, False),
        (["postgres", "duckdb"], True, False),  # mixed: Postgres is the engine
        ([], False, False),
    ],
)
def test_engine_rules(destinations, has_duckdb, is_duckdb):
    recipe = _recipe(*destinations)
    assert engine.has_duckdb(recipe) is has_duckdb
    assert engine.is_duckdb(recipe) is is_duckdb


def test_has_duckdb_needs_a_version():
    assert not engine.has_duckdb(_recipe("duckdb", version=None))
    with pytest.raises(ValueError, match="version"):
        engine.duckdb_path(_recipe("duckdb", version=None))


@pytest.fixture
def engines(monkeypatch):
    """An empty engine registry, restored after."""
    monkeypatch.setattr(engine, "_engines", {})
    return engine


class FakeEngine:
    def __init__(self, *, schema, path):
        self.schema, self.path = schema, path


def test_get_unregistered_names_the_registered(engines):
    engines.register_engine("postgres", FakeEngine)
    with pytest.raises(engine.EngineError, match=r"'duckdb'.*\['postgres'\]"):
        engines.get("duckdb", schema="s")


def test_register_replaces_and_lists(engines):
    engines.register_engine("duckdb", FakeEngine, origin="first")
    engines.register_engine("duckdb", FakeEngine, origin="second")
    engines.register_engine("postgres", FakeEngine)
    assert [(r.name, r.origin) for r in engines.registered()] == [
        ("duckdb", "second"),
        ("postgres", None),
    ]
    engines.unregister_engine("duckdb")
    assert [r.name for r in engines.registered()] == ["postgres"]


def test_for_recipe_resolves_by_name(engines, tmp_path, monkeypatch):
    """The recipe picks the name; the registry builds it with the build's schema and,
    for duckdb, its file."""
    monkeypatch.setenv("BUILD_ENV_ROOT_DIR", str(tmp_path))
    monkeypatch.delenv("BUILD_ENV_OUTPUT_DIR", raising=False)
    engines.register_engine("postgres", FakeEngine)
    engines.register_engine("duckdb", FakeEngine)

    pg = engines.for_recipe(_recipe("postgres"), schema="b1")
    assert (pg.schema, pg.path) == ("b1", None)  # type: ignore[attr-defined]

    duck = engines.for_recipe(_recipe("duckdb"), schema="b1")
    assert duck.path == tmp_path / "t_24Q1.duckdb"  # type: ignore[attr-defined]
    assert engines.engine_name(_recipe("postgres", "duckdb")) == "postgres"


def test_a_registered_duckdb_engine_is_an_engine(engines, tmp_path):
    from dcpy.utils.duckdb import DuckDBClient
    from dcpy.utils.engines import Engine

    engines.register_engine(
        "duckdb", lambda *, schema, path: DuckDBClient(db_path=path, schema=schema)
    )
    client = engines.get("duckdb", schema="s", path=tmp_path / "x.duckdb")
    try:
        assert isinstance(client, Engine)
        assert client.relation("x") == "s.x"
    finally:
        client.close()  # type: ignore[attr-defined]

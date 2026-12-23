from unittest.mock import patch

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


def test_for_recipe(tmp_path, monkeypatch):
    monkeypatch.setenv("BUILD_ENV_ROOT_DIR", str(tmp_path))
    monkeypatch.delenv("BUILD_ENV_OUTPUT_DIR", raising=False)
    with patch.object(engine, "postgres_client") as pg:
        assert engine.for_recipe(_recipe("postgres")) is pg.return_value
    client = engine.for_recipe(_recipe("duckdb"))
    try:
        assert client.relation("x") == f"{client.schema}.x"
        assert (tmp_path / "t_24Q1.duckdb").exists()
    finally:
        client.close()  # type: ignore[attr-defined]

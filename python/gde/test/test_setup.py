"""dcpy.gde.setup(): what it registers, idempotence, the overlay hook, and the CLI it fronts."""

import os
import subprocess
import sys
import types

import pytest
from typer.testing import CliRunner

import dcpy.gde
from dcpy.gde import _cli, registrations
from dcpy.lifecycle import connector_registry, setup, versions
from dcpy.lifecycle.ingest import groups


def test_setup_registers_dcps_config():
    names = connector_registry.connectors.list_registered()
    assert len(names) == 28
    assert {
        "edm.recipes.datasets",
        "do.edm.recipes.datasets",
        "inbox",
        "ginger",
    } <= set(names)
    assert [s.scheme for s in versions.schemes()] == list(registrations.VERSION_SCHEMES)
    assert set(groups.groups()) == {
        "open_data",
        "arcgis_feature_server",
        "bytes_quarterly",
    }
    assert setup.ran()[0] == "dcpy.gde"


def test_setup_is_idempotent():
    before = connector_registry.connectors["edm.recipes.datasets"]
    dcpy.gde.setup()
    dcpy.gde.setup()
    assert connector_registry.connectors["edm.recipes.datasets"] is before
    assert setup.ran().count("dcpy.gde") == 1
    assert len(versions.schemes()) == len(registrations.VERSION_SCHEMES)


@pytest.fixture
def overlay(monkeypatch):
    """A DCPY_SETUP_EXTRA module registering one more connector."""
    from dcpy.connectors.web import WebConnector

    module = types.ModuleType("gde_test_overlay")

    def overlay_setup():
        connector_registry.connectors.register_factory(
            WebConnector, conn_type="overlay.web", origin="gde_test_overlay"
        )

    module.setup = overlay_setup  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "gde_test_overlay", module)
    monkeypatch.setenv(setup.SETUP_EXTRA_ENV_VAR, "gde_test_overlay:setup")
    yield
    monkeypatch.undo()
    setup._ran.pop("gde_test_overlay:setup", None)
    connector_registry.reload()


def test_overlay_runs_after_setup(overlay):
    dcpy.gde.setup()
    assert setup.ran() == ["dcpy.gde", "gde_test_overlay:setup"]
    assert "overlay.web" in connector_registry.connectors
    result = CliRunner().invoke(_cli.app(), ["doctor"])
    assert "Setup (dcpy.gde + gde_test_overlay:setup)" in result.output


def test_cli_mounts_the_package_clis():
    result = CliRunner().invoke(_cli.app(), ["--help"])
    assert result.exit_code == 0, result.output
    for command in ["lifecycle", "connectors", "utils", "services", "doctor"]:
        assert command in result.output


def _fresh(code: str, **env: str) -> subprocess.CompletedProcess:
    """`code` in a new process, with DCPY_SETUP/DCPY_SETUP_EXTRA only as given."""
    base = {
        k: v
        for k, v in os.environ.items()
        if k not in ("DCPY_SETUP", "DCPY_SETUP_EXTRA")
    }
    return subprocess.run(
        [sys.executable, "-c", code],
        env={**base, "AWS_S3_ENDPOINT": "https://s3.example.test", **env},
        capture_output=True,
        text=True,
    )


FIRST_LOOKUP = """
from dcpy.lifecycle import setup, versions
from dcpy.lifecycle.connector_registry import connectors
print(len(connectors.list_registered()), setup.describe(), len(versions.schemes()))
"""


def test_dcpy_setup_configures_a_fresh_process_on_first_lookup():
    result = _fresh(FIRST_LOOKUP, DCPY_SETUP="dcpy.gde:setup")
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == "28 ['dcpy.gde via DCPY_SETUP'] 5"


def test_without_dcpy_setup_only_base_registrations():
    result = _fresh(FIRST_LOOKUP)
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == "0 [] 3"


def test_bad_dcpy_setup_errors_clearly():
    result = _fresh(FIRST_LOOKUP, DCPY_SETUP="dcpy.gde:nope")
    assert result.returncode != 0
    assert "SetupError: DCPY_SETUP=dcpy.gde:nope: can't load it" in result.stderr


def test_gde_cli_with_dcpy_setup_registers_once():
    code = """
from dcpy.gde import registrations
calls = []
register = registrations.register
registrations.register = lambda: (calls.append(1), register())
from dcpy.gde import _cli
from dcpy.lifecycle import setup
from dcpy.lifecycle.connector_registry import connectors
_cli.app()
print(len(calls), setup.describe(), len(connectors.list_registered()))
"""
    result = _fresh(code, DCPY_SETUP="dcpy.gde:setup")
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == "1 ['dcpy.gde'] 28"


def test_setup_registers_build_engines(tmp_path, monkeypatch):
    from dcpy.connectors.registry import ConnectorConfigError
    from dcpy.lifecycle.builds import engine
    from dcpy.utils.engines import Engine

    assert {r.name: r.origin for r in engine.registered()} == {
        "postgres": "dcpy.gde",
        "duckdb": "dcpy.gde",
    }
    duck = engine.get("duckdb", schema="b1", path=tmp_path / "b.duckdb")
    try:
        assert isinstance(duck, Engine)
        assert duck.schema == "b1"
    finally:
        duck.close()  # type: ignore[attr-defined]
    # Postgres reads its server when built: unset, it fails naming the variable
    monkeypatch.delenv("BUILD_ENGINE_SERVER", raising=False)
    with pytest.raises(ConnectorConfigError, match="BUILD_ENGINE_SERVER"):
        engine.get("postgres", schema="b1")

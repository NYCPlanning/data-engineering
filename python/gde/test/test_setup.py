"""dcpy.gde.setup(): what it registers, idempotence, the overlay hook, and the CLI it fronts."""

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
    assert len(names) == 26
    assert {"edm.recipes.datasets", "do.edm.recipes.datasets", "ginger"} <= set(names)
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

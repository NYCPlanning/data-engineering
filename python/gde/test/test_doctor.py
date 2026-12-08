"""`dcpy doctor` through DCP's CLI (python -m dcpy.gde), after dcpy.gde.setup()."""

import pytest
from typer.testing import CliRunner

from dcpy.gde import _cli
from dcpy.lifecycle import connector_registry

runner = CliRunner()

DO_KEYS = {"DO_S3_ACCESS_KEY_ID": "do-id", "DO_S3_SECRET_ACCESS_KEY": "do-secret"}
# the approval label on QA issues (dcpy.gde.connectors.github_approvals)
APPROVALS = {"GDE_APPROVAL_LABEL": "approved"}


@pytest.fixture
def env(monkeypatch):
    monkeypatch.setenv("AWS_S3_ENDPOINT", "https://s3.example.test")
    monkeypatch.delenv("DCPY_S3_ENDPOINT_DENYLIST", raising=False)
    for k, v in {**DO_KEYS, **APPROVALS}.items():
        monkeypatch.setenv(k, v)
    connector_registry.reload()
    yield monkeypatch
    monkeypatch.undo()
    connector_registry.reload()


def test_doctor_passes_on_dcp_setup(env):
    result = runner.invoke(_cli.app(), ["doctor"])
    assert result.exit_code == 0, result.output
    assert "[✓] Setup (dcpy.gde)" in result.output
    assert "[✓] Connectors (27 of 27 build)" in result.output

    verbose = runner.invoke(_cli.app(), ["doctor", "-v"])
    assert (
        "edm.recipes.datasets: dcpy.connectors.ingest_datastore.Connector from dcpy.gde"
        in verbose.output
    )
    assert "[✓] Stores (8 of 8 registered)" in verbose.output
    assert "dcpy-gde" in verbose.output
    assert (
        "[✓] Version schemes (MajorMinor, Date, SchoolYear, CapitalBudget, GeosupportRelease)"
        in verbose.output
    )
    assert "4. capital_budget: dcpy.gde.versions:CapitalBudget (dcpy.gde)" in (
        verbose.output
    )


def test_doctor_fails_on_do_without_keys(env):
    for var in DO_KEYS:
        env.delenv(var)
    connector_registry.reload()
    result = runner.invoke(_cli.app(), ["doctor"])
    assert result.exit_code == 1
    assert "[✗] Connectors (26 of 27 build)" in result.output
    assert "DO_S3_ACCESS_KEY_ID isn't set" in result.output


def test_doctor_fails_without_an_approval_label(env):
    env.delenv("GDE_APPROVAL_LABEL")
    connector_registry.reload()
    result = runner.invoke(_cli.app(), ["doctor"])
    assert result.exit_code == 1
    assert "GDE_APPROVAL_LABEL isn't set" in result.output


def test_doctor_marks_do_connector_denylist_exempt(env):
    env.setenv("DCPY_S3_ENDPOINT_DENYLIST", "nyc3.digitaloceanspaces.com")
    result = runner.invoke(_cli.app(), ["doctor", "-v"])
    assert (
        "do.edm.recipes.datasets: dcpy.connectors.ingest_datastore.Connector from dcpy.gde"
        in result.output
    )
    assert "(exempt from DCPY_S3_ENDPOINT_DENYLIST)" in result.output

"""`dcpy doctor` on DCP's own connector files."""

import typer
from typer.testing import CliRunner

from dcpy.gde import config
from dcpy.lifecycle import connector_registry, doctor

runner = CliRunner()


def _app() -> typer.Typer:
    app = typer.Typer()
    app.command("doctor")(doctor.cli)
    app.command("other")(lambda: None)  # so typer keeps "doctor" as a subcommand
    return app


def test_doctor_passes_on_dcp_connectors(monkeypatch):
    monkeypatch.setenv("DCPY_CONFIG", str(config.CONNECTORS))
    monkeypatch.setenv("AWS_S3_ENDPOINT", "https://s3.example.test")
    connector_registry.reload()
    result = runner.invoke(_app(), ["doctor"])
    assert result.exit_code == 0, result.output
    assert "[✓] Config" in result.output
    assert "[✓] Connectors (25 of 25 build)" in result.output

    verbose = runner.invoke(_app(), ["doctor", "-v"])
    assert (
        "edm.recipes.datasets: dcpy.connectors.ingest_datastore.Connector"
        in verbose.output
    )
    assert "gde/config/gde.yml" in verbose.output
    assert "[✓] Stores (7 of 7 registered)" in verbose.output
    assert "dcpy-gde" in verbose.output
    assert (
        "[✓] Version schemes (MajorMinor, Date, SchoolYear, CapitalBudget, GeosupportRelease)"
        in verbose.output
    )
    assert (
        "4. capital_budget: dcpy.gde.versions:CapitalBudget (python/gde/dcpy/gde/config/gde.yml)"
        in verbose.output
    )


def test_doctor_fails_on_do_without_keys(monkeypatch):
    monkeypatch.setenv("DCPY_CONFIG", f"{config.CONNECTORS}:{config.DO_CONNECTORS}")
    for var in ["DO_S3_ACCESS_KEY_ID", "DO_S3_SECRET_ACCESS_KEY"]:
        monkeypatch.delenv(var, raising=False)
    connector_registry.reload()
    result = runner.invoke(_app(), ["doctor"])
    assert result.exit_code == 1
    assert "[✗] Connectors (25 of 26 build)" in result.output
    assert "DO_S3_ACCESS_KEY_ID isn't set" in result.output


def test_doctor_marks_do_connector_denylist_exempt(monkeypatch):
    monkeypatch.setenv("DCPY_CONFIG", f"{config.CONNECTORS}:{config.DO_CONNECTORS}")
    monkeypatch.setenv("DO_S3_ACCESS_KEY_ID", "do-id")
    monkeypatch.setenv("DO_S3_SECRET_ACCESS_KEY", "do-secret")
    monkeypatch.setenv("DCPY_S3_ENDPOINT_DENYLIST", "nyc3.digitaloceanspaces.com")
    connector_registry.reload()
    result = runner.invoke(_app(), ["doctor", "-v"])
    assert (
        "do.edm.recipes.datasets: dcpy.connectors.ingest_datastore.Connector from "
        in result.output
    )
    assert "(exempt from DCPY_S3_ENDPOINT_DENYLIST)" in result.output

import typer
from typer.testing import CliRunner

from dcpy.connectors.doctor import Section
from dcpy.lifecycle import connector_registry, dcp_config, doctor

runner = CliRunner()


def _app() -> typer.Typer:
    app = typer.Typer()
    app.command("doctor")(doctor.cli)
    app.command("other")(lambda: None)  # so typer keeps "doctor" as a subcommand
    return app


def test_doctor_passes_on_dcp_config(monkeypatch):
    monkeypatch.setenv("DCPY_CONFIG", str(dcp_config.CONNECTORS))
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


def test_doctor_fails_on_az_without_keys(monkeypatch):
    monkeypatch.setenv(
        "DCPY_CONFIG", f"{dcp_config.CONNECTORS}:{dcp_config.AZ_CONNECTORS}"
    )
    for var in ["AZ_S3_ENDPOINT", "AZ_S3_ACCESS_KEY_ID", "AZ_S3_SECRET_ACCESS_KEY"]:
        monkeypatch.delenv(var, raising=False)
    connector_registry.reload()
    try:
        result = runner.invoke(_app(), ["doctor"])
    finally:
        monkeypatch.undo()
        connector_registry.reload()
    assert result.exit_code == 1
    assert "[✗] Connectors (25 of 32 build)" in result.output
    assert "AZ_S3_ENDPOINT isn't set" in result.output


def test_registered_sections_run_and_a_broken_one_is_contained(monkeypatch):
    extra = Section("Extra")
    extra.warn("something to look at")

    def broken(options):
        raise RuntimeError("bad check")

    monkeypatch.setattr(doctor, "_sections", list(doctor._sections))
    doctor.register_section(lambda options: extra)
    doctor.register_section(broken)
    names = [s.name for s in doctor.run(doctor.Options())]
    assert names[-2:] == ["Extra", "broken"]
    sections = doctor.run(doctor.Options())
    assert "bad check" in sections[-1].render()

import os

import pytest
import typer
from typer.testing import CliRunner

from dcpy.connectors.doctor import Section
from dcpy.connectors.registry import ConnectorConfigError
from dcpy.connectors.web import WebConnector
from dcpy.lifecycle import connector_registry, doctor, setup, versions

runner = CliRunner()


def _app() -> typer.Typer:
    app = typer.Typer()
    app.command("doctor")(doctor.cli)
    app.command("other")(lambda: None)  # so typer keeps "doctor" as a subcommand
    return app


@pytest.fixture
def clean_registry():
    connector_registry.connectors.clear()
    yield connector_registry.connectors
    connector_registry.reload()


def test_doctor_cli(monkeypatch, clean_registry):
    monkeypatch.setenv("AWS_S3_ENDPOINT", "https://s3.example.test")
    monkeypatch.delenv("DOCTOR_UNSET", raising=False)

    def conn_type():
        if "DOCTOR_UNSET" not in os.environ:
            raise ConnectorConfigError("Environment variable DOCTOR_UNSET isn't set")
        return {"conn_type": os.environ["DOCTOR_UNSET"]}

    clean_registry.register_factory(WebConnector, conn_type="web")
    clean_registry.register_factory(WebConnector, conn_type="broken", kwargs=conn_type)
    result = runner.invoke(_app(), ["doctor"])
    assert result.exit_code == 1
    # nothing ran a setup here: a warning naming dcpy.gde
    assert "[!] Setup" in result.output
    assert "python -m dcpy.gde" in result.output
    assert "[✗] Connectors (1 of 2 build)" in result.output
    assert "DOCTOR_UNSET isn't set" in result.output

    monkeypatch.setenv("DOCTOR_UNSET", "file_download")
    connector_registry.connectors.register_factory(
        WebConnector, conn_type="broken", kwargs=conn_type
    )
    result = runner.invoke(_app(), ["doctor", "-v"])
    assert result.exit_code == 0, result.output
    assert "web: dcpy.connectors.web.WebConnector" in result.output


def test_setup_section_names_the_setups_that_ran(monkeypatch):
    monkeypatch.setattr(setup, "_ran", {"house": lambda: None})
    sections = {s.name: s for s in doctor.run(doctor.Options())}
    assert sections["Setup"].summary == "house"


def test_registered_sections_run_and_a_broken_one_is_contained(monkeypatch):
    extra = Section("Extra")
    extra.warn("something to look at")

    def broken(options):
        raise RuntimeError("bad check")

    monkeypatch.setattr(doctor, "_sections", list(doctor._sections))
    doctor.register_section(lambda options: extra)
    doctor.register_section(broken)
    sections = doctor.run(doctor.Options())
    assert [s.name for s in sections][-2:] == ["Extra", "broken"]
    assert "bad check" in sections[-1].render()


def test_stores_section(monkeypatch, clean_registry):
    clean_registry.register_factory(WebConnector, conn_type="edm.publishing.builds")
    clean_registry.register_factory(WebConnector, conn_type="my_drafts")
    monkeypatch.setenv("DCPY_DRAFTS_CONNECTOR", "my_drafts")
    section = doctor.stores_section()
    rendered = section.render(verbose=True)
    assert section.summary == "2 of 9 registered"
    assert "builds.builds: edm.publishing.builds (DCPY_BUILDS_CONNECTOR)" in rendered
    assert "builds.drafts: my_drafts (DCPY_DRAFTS_CONNECTOR)" in rendered
    assert "! builds.plan: edm.publishing.plan isn't registered" in rendered
    assert "dcpy-lifecycle" in rendered
    assert "stores outside test-publishing/builds/ are immutable" in rendered


def test_version_schemes_section():
    versions.clear_schemes()
    section = doctor.version_schemes_section()
    assert section.summary == "MajorMinor, Date, SchoolYear"
    assert (
        "2. date: dcpy.lifecycle.versions:Date (lifecycle default: no scheme registered)"
        in section.render(verbose=True)
    )


def test_connectivity_only_with_network(monkeypatch):
    from dcpy.connectors import checks
    from dcpy.connectors.checks import CheckResult
    from dcpy.lifecycle import connectivity

    def no_network(*args, **kwargs):
        raise AssertionError("no network calls without --network")

    monkeypatch.setattr(connectivity, "source_hosts", no_network)
    monkeypatch.setattr(checks, "check_connectors", no_network)
    assert doctor.connectivity_section(doctor.Options()) is None
    assert "Connectivity" not in [s.name for s in doctor.run(doctor.Options())]

    host = connectivity.SourceHost("blocked.test", 443, "https://blocked.test/", ["t"])
    monkeypatch.setattr(connectivity, "source_hosts", lambda: [host])
    monkeypatch.setattr(
        connectivity,
        "check_source_hosts",
        lambda hosts: [(h, CheckResult.failed("tcp", "timed out")) for h in hosts],
    )
    monkeypatch.setattr(checks, "check_connectors", lambda registry: [])
    section = doctor.connectivity_section(doctor.Options(network=True))
    assert section is not None
    assert "✗ host blocked.test:443: failed at tcp: timed out (used by t)" in (
        section.render()
    )


def test_launch_choices_section(monkeypatch):
    from dcpy.connectors.doctor import render
    from dcpy.lifecycle.launch import choices

    def missing():
        raise FileNotFoundError("Ingest template directory not found: nope")

    monkeypatch.setattr(choices, "products", lambda: ["template"])
    monkeypatch.setattr(choices, "ingest_templates", missing)

    section = doctor.launch_choices_section()
    rendered = render([section], verbose=True)
    assert "products: 1" in rendered
    assert "ingest templates: can't list them" in rendered
    assert section.summary == "1 products"


def test_storage_destinations_section():
    from types import SimpleNamespace

    from dcpy.connectors import filesystem
    from dcpy.connectors.registry import ConnectorRegistry

    def dest(dest_id, dest_type, custom):
        return {
            "destination_type": dest_type,
            "destination_path": f"p.d.{dest_id}",
            "custom": custom,
        }

    dests = {
        "p": [
            dest("ok", "storage", {"connector": "store"}),
            dest("missing", "storage", {"connector": "nope"}),
            dest("bad", "storage", {"path": "x"}),
            dest("socrata", "socrata", {"four_four": "abcd-1234"}),
        ]
    }

    def product(name):
        if name == "broken":
            raise ValueError("bad yaml")
        return SimpleNamespace(all_destinations=lambda: dests[name])

    org_md = SimpleNamespace(
        metadata=SimpleNamespace(products=["p", "broken"]), product=product
    )
    registry: ConnectorRegistry = ConnectorRegistry()
    registry.register(filesystem.Connector(), conn_type="store")

    section = doctor.storage_destinations_section(org_md, registry)  # type: ignore[arg-type]
    rendered = section.render(verbose=True)
    assert section.summary == "3 found"
    assert "• p.d.ok: store, {product}/{version}/{dataset}" in rendered
    assert "✗ p.d.missing: connector 'nope' isn't registered" in rendered
    assert "✗ p.d.bad: ValidationError" in rendered
    assert "! broken: metadata didn't load: ValueError: bad yaml" in rendered
    assert "socrata" not in rendered


def test_storage_destinations_skipped_without_products(monkeypatch):
    def fail(**_):
        raise AssertionError("product metadata shouldn't load")

    monkeypatch.setattr(doctor.product_metadata, "load", fail)
    section = doctor._storage_destinations(doctor.Options())
    assert section.render() == "[✓] Storage destinations (skipped: use --products)"


def test_storage_destinations_with_products(monkeypatch):
    from types import SimpleNamespace

    org_md = SimpleNamespace(metadata=SimpleNamespace(products=[]))
    monkeypatch.setattr(doctor.product_metadata, "load", lambda **_: org_md)
    section = doctor._storage_destinations(doctor.Options(products=True))
    assert section.summary == "0 found"


def test_version_schemes_section_lists_products_schemes():
    text = doctor.version_schemes_section().render(verbose=True)
    assert "product pluto: major_minor, 4 a year, 2 minors each" in text


def test_build_engines_section(monkeypatch):
    from dcpy.lifecycle.builds import engine

    monkeypatch.setattr(engine, "_engines", {})
    section = doctor.build_engines_section()
    assert section.summary == "none"
    assert "! postgres isn't registered" in section.render(verbose=True)

    def factory(*, schema, path):
        raise AssertionError("doctor doesn't build engines")

    engine.register_engine("postgres", factory, origin="here")
    engine.register_engine("duckdb", factory, origin="here")
    rendered = doctor.build_engines_section().render(verbose=True)
    assert "[✓] Build engines (postgres, duckdb)" in rendered
    assert "test_build_engines_section.<locals>.factory (here)" in rendered

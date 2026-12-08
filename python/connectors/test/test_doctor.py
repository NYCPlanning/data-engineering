import os

import pytest

from dcpy.connectors import doctor
from dcpy.connectors.checks import CheckResult, CheckStatus, ConnectorCheck
from dcpy.connectors.doctor import Section, Status
from dcpy.connectors.registry import ConnectorConfigError, ConnectorRegistry
from dcpy.connectors.sftp import SFTPConnector
from dcpy.connectors.web import WebConnector


def require(name: str) -> str:
    if name not in os.environ:
        raise ConnectorConfigError(f"Environment variable {name} isn't set")
    return os.environ[name]


@pytest.fixture
def registry(monkeypatch):
    monkeypatch.delenv("DOCTOR_MISSING_VAR", raising=False)
    monkeypatch.setenv("AWS_S3_ENDPOINT", "https://s3.example.test")
    monkeypatch.delenv("DCPY_S3_ENDPOINT_DENYLIST", raising=False)
    reg = ConnectorRegistry()
    reg.register_factory(WebConnector, conn_type="web", origin="test.setup")
    reg.register_factory(
        WebConnector,
        conn_type="secretive",
        kwargs=lambda: {"conn_type": os.environ.get("WEB_TYPE") or "file_download"},
        origin="test.setup",
    )
    reg.register_factory(
        WebConnector,
        conn_type="needs_var",
        kwargs=lambda: {"conn_type": require("DOCTOR_MISSING_VAR")},
        origin="test.setup",
    )
    return reg


def test_section_status_is_worst_line():
    s = Section("x")
    s.info("fine")
    assert s.status is Status.OK
    s.warn("hmm")
    assert s.status is Status.WARN
    s.fail("no")
    assert s.status is Status.FAIL


def test_render_hides_info_unless_verbose():
    s = Section("Thing", summary="2 checks")
    s.info("all good")
    s.warn("look at this")
    assert s.render() == "[!] Thing (2 checks)\n    ! look at this"
    assert "    • all good" in s.render(verbose=True)


def test_render_summary_and_exit_code():
    ok, bad = Section("ok"), Section("bad")
    bad.fail("broken")
    assert doctor.render([ok]).endswith("No issues found!")
    assert doctor.render([ok, bad]).endswith("issues in 1 section.")
    assert doctor.exit_code([ok]) == 0
    warn = Section("warn")
    warn.warn("meh")
    assert doctor.exit_code([ok, warn]) == 0
    assert doctor.exit_code([ok, warn, bad]) == 1


def test_mask_secrets():
    masked = doctor.mask_secrets(
        {
            "s3_access_key_id": "id",
            "S3_SECRET_ACCESS_KEY": "s",
            "password": "p",
            "api_token": "t",
            "private_key_path": "",
            "nested": {"token": "t", "bucket": "b"},
            "hostname": "h",
        }
    )
    assert masked == {
        "s3_access_key_id": "****",
        "S3_SECRET_ACCESS_KEY": "****",
        "password": "****",
        "api_token": "****",
        "private_key_path": "",
        "nested": {"token": "****", "bucket": "b"},
        "hostname": "h",
    }


def test_setup_section(monkeypatch):
    monkeypatch.setenv("AWS_S3_ENDPOINT", "https://s3.example.test")
    monkeypatch.delenv("DCPY_S3_ENDPOINT_DENYLIST", raising=False)
    section = doctor.setup_section(["house", "overlay:setup"])
    assert section.status is Status.OK
    assert section.render() == "[✓] Setup (house + overlay:setup)"
    assert "AWS_S3_ENDPOINT=https://s3.example.test" in section.render(verbose=True)


def test_setup_section_nothing_ran(monkeypatch):
    monkeypatch.delenv("AWS_S3_ENDPOINT", raising=False)
    section = doctor.setup_section([], hint="Run the house setup.")
    assert section.status is Status.WARN
    assert "no setup ran: only base registrations. Run the house setup." in (
        section.render()
    )
    assert "! AWS_S3_ENDPOINT isn't set" in section.render()


def test_setup_section_denied_endpoint(monkeypatch):
    monkeypatch.setenv("AWS_S3_ENDPOINT", "https://s3.example.test")
    monkeypatch.setenv("DCPY_S3_ENDPOINT_DENYLIST", "example.test")
    section = doctor.setup_section(["house"])
    assert section.status is Status.FAIL
    assert "denied by DCPY_S3_ENDPOINT_DENYLIST" in section.render()


def test_connectors_section_names_the_missing_var(registry):
    section = doctor.connectors_section(registry)
    assert section.status is Status.FAIL
    assert section.summary == "2 of 3 build"
    assert (
        "✗ needs_var: ConnectorConfigError: Environment variable DOCTOR_MISSING_VAR isn't set"
        in section.render()
    )


def test_connectors_section_verbose_detail(registry, monkeypatch):
    monkeypatch.setenv("DOCTOR_MISSING_VAR", "file_download")
    section = doctor.connectors_section(registry)
    assert section.status is Status.OK
    text = section.render(verbose=True)
    assert "web: dcpy.connectors.web.WebConnector from test.setup" in text
    assert "conn_type='file_download'" in text


def test_connectors_section_masks_kwargs():
    reg = ConnectorRegistry()
    reg.register_factory(
        SFTPConnector,
        conn_type="c",
        kwargs={"hostname": "h", "username": "u", "port": 22, "password": "hunter2"},
    )
    text = doctor.connectors_section(reg).render(verbose=True)
    assert "hunter2" not in text
    assert "password='****'" in text


def test_hand_registered_connectors_have_no_origin():
    reg = ConnectorRegistry()
    reg.register(WebConnector())
    text = doctor.connectors_section(reg).render(verbose=True)
    assert "file_download: dcpy.connectors.web.WebConnector\n" in text + "\n"


def test_empty_registry_warns():
    section = doctor.connectors_section(ConnectorRegistry())
    assert section.status is Status.WARN


def test_connectivity_section():
    ok = CheckResult(CheckStatus.OK, "HTTP 200 OK", latency_ms=12.0)
    section = doctor.connectivity_section(
        [
            ConnectorCheck("web", "WebConnector", CheckResult.not_implemented()),
            ConnectorCheck("store", "S3", ok),
            ConnectorCheck("sftp", "SFTP", CheckResult.failed("tcp", "refused", 5.0)),
        ],
        [
            ("a.test:443", ["t1", "t2", "t3", "t4"], ok),
            ("b.test:443", [], CheckResult.failed("dns", "gaierror")),
        ],
    )
    text = section.render(verbose=True)
    assert section.status is Status.FAIL
    assert "✗ connector sftp: failed at tcp, 5 ms: refused" in text
    assert "• connector store: ok, 12 ms: HTTP 200 OK" in text
    assert "• connector web: not implemented" in text
    assert (
        "host a.test:443: ok, 12 ms: HTTP 200 OK (used by t1, t2, t3 +1 more)" in text
    )
    assert "✗ host b.test:443: failed at dns: gaierror (used by nothing)" in text
    assert "hosts: 1 ok, 1 failed" in section.summary

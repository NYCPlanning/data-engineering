from pathlib import Path

import pytest

from dcpy.connectors import doctor
from dcpy.connectors.doctor import Section, Status
from dcpy.connectors.hybrid_pathed_storage import PathedStorageConnector, StorageType
from dcpy.connectors.registry import ConnectorRegistry
from dcpy.connectors.web import WebConnector

WEB = "dcpy.connectors.web:WebConnector"


def local_storage(*, conn_type: str, local_dir: str) -> PathedStorageConnector:
    return PathedStorageConnector.from_storage_kwargs(
        conn_type=conn_type,
        storage_backend=StorageType.LOCAL,
        local_dir=Path(local_dir),
        _validate_root_path=False,
    )


@pytest.fixture
def config(tmp_path, monkeypatch):
    path = tmp_path / "connectors.yml"
    path.write_text(
        f"""
connectors:
  web: {{factory: "{WEB}"}}
  secretive:
    factory: "{WEB}"
    kwargs: {{conn_type: "${{WEB_TYPE:-file_download}}"}}
  needs_var:
    factory: "{WEB}"
    kwargs: {{conn_type: "${{DOCTOR_MISSING_VAR}}"}}
"""
    )
    monkeypatch.setenv("DCPY_CONFIG", str(path))
    monkeypatch.delenv("DOCTOR_MISSING_VAR", raising=False)
    monkeypatch.setenv("AWS_S3_ENDPOINT", "https://s3.example.test")
    monkeypatch.delenv("DCPY_S3_ENDPOINT_DENYLIST", raising=False)
    return path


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


def test_config_section(config):
    section = doctor.config_section()
    assert section.status is Status.OK
    assert section.summary == "DCPY_CONFIG: 1 file"
    text = section.render(verbose=True)
    assert f"{config}: 3 connectors" in text
    assert "AWS_S3_ENDPOINT=https://s3.example.test" in text


def test_config_section_unset(monkeypatch):
    monkeypatch.delenv("DCPY_CONFIG", raising=False)
    monkeypatch.delenv("AWS_S3_ENDPOINT", raising=False)
    section = doctor.config_section()
    assert section.status is Status.FAIL
    assert "DCPY_CONFIG isn't set" in section.render()
    assert "! AWS_S3_ENDPOINT isn't set" in section.render()


def test_config_section_bad_files(config, tmp_path, monkeypatch):
    broken = tmp_path / "broken.yml"
    broken.write_text("conectors: {}")
    monkeypatch.setenv("DCPY_CONFIG", f"{config}:{tmp_path / 'nope.yml'}:{broken}")
    text = doctor.config_section().render()
    assert "nope.yml: not found" in text
    assert f"! {broken}: section 'conectors' isn't read by any loaded package" in text


def test_config_section_denied_endpoint(config, monkeypatch):
    monkeypatch.setenv("DCPY_S3_ENDPOINT_DENYLIST", "example.test")
    section = doctor.config_section()
    assert section.status is Status.FAIL
    assert "denied by DCPY_S3_ENDPOINT_DENYLIST" in section.render()


def test_connectors_section_names_the_missing_var(config):
    section = doctor.connectors_section(ConnectorRegistry.from_config())
    assert section.status is Status.FAIL
    assert section.summary == "2 of 3 build"
    assert (
        "✗ needs_var: ConnectorConfigError: Environment variable DOCTOR_MISSING_VAR isn't set"
        in section.render()
    )


def test_connectors_section_verbose_detail(config, monkeypatch):
    monkeypatch.setenv("DOCTOR_MISSING_VAR", "file_download")
    section = doctor.connectors_section(ConnectorRegistry.from_config())
    assert section.status is Status.OK
    text = section.render(verbose=True)
    assert "web: dcpy.connectors.web.WebConnector from " in text
    assert "connectors.yml" in text
    assert "conn_type='file_download'" in text


def test_connectors_section_masks_kwargs(tmp_path, monkeypatch):
    path = tmp_path / "c.yml"
    path.write_text(
        'connectors: {c: {factory: "dcpy.connectors.sftp:SFTPConnector", '
        'kwargs: {hostname: h, username: u, port: 22, password: "${DOCTOR_PW}"}}}'
    )
    monkeypatch.setenv("DOCTOR_PW", "hunter2")
    text = doctor.connectors_section(ConnectorRegistry.from_config([path])).render(
        verbose=True
    )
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


def test_network_checks_storage_roots(tmp_path):
    (tmp_path / "there").mkdir()
    reg = ConnectorRegistry()
    reg.register(local_storage(conn_type="present", local_dir=str(tmp_path / "there")))
    reg.register(local_storage(conn_type="absent", local_dir=str(tmp_path / "gone")))
    reg.register(WebConnector())

    without = doctor.connectors_section(reg)
    assert without.status is Status.OK
    assert "exists" not in without.render(verbose=True)

    section = doctor.connectors_section(reg, network=True)
    text = section.render(verbose=True)
    assert "present: reachable" in text
    assert "! absent:" in text and "not found" in text
    assert "file_download: reachable" not in text
    assert section.status is Status.WARN


def test_network_failure_is_reported_per_connector(monkeypatch):
    conn = local_storage(conn_type="flaky", local_dir="/tmp")
    monkeypatch.setattr(
        doctor, "_check_reachable", lambda c: (_ for _ in ()).throw(OSError("timeout"))
    )
    reg = ConnectorRegistry()
    reg.register(conn)
    text = doctor.connectors_section(reg, network=True).render()
    assert "✗ flaky: unreachable: OSError: timeout" in text

"""check() on every connector DCP registers, with the network stubbed out."""

from dcpy.connectors import checks
from dcpy.connectors.checks import CheckResult, CheckStatus

from .test_connectors_config import DO_ENV, registry  # noqa: F401

NOT_IMPLEMENTED = {"file_download", "api", "local_file"}


def test_every_dcp_connector_implements_check(registry, monkeypatch):  # noqa: F811
    for var, value in DO_ENV.items():
        monkeypatch.setenv(var, value)
    requested = []

    def fake_url(url, timeout=checks.DEFAULT_TIMEOUT_SECONDS):
        requested.append(url)
        return CheckResult(CheckStatus.OK, "HTTP 200 OK")

    tcp = []

    def blocked_tcp(host, port, timeout=None):
        tcp.append((host, port))
        return CheckResult.failed("tcp", "blocked"), None

    monkeypatch.setattr(checks, "check_url", fake_url)
    monkeypatch.setattr(checks, "check_tcp", blocked_tcp)
    monkeypatch.setenv("AXWAY_SFTP_HOST", "sftp.example.test")

    results = {c.name: c.result for c in checks.check_connectors(registry())}
    assert len(results) == 27

    not_implemented = {
        n for n, r in results.items() if r.status is CheckStatus.NOT_IMPLEMENTED
    }
    assert not_implemented == NOT_IMPLEMENTED
    # storage (the default S3 endpoint, DigitalOcean's) and SFTP reach the network through
    # check_tcp first
    tcp_checked = {n for n, r in results.items() if r.stage == "tcp"}
    assert {n for n in results if n.startswith(("edm.", "do."))} | {
        "s3",
        "axway",
    } == tcp_checked
    assert ("s3.example.test", 443) in tcp
    assert ("nyc3.digitaloceanspaces.com", 443) in tcp
    assert ("sftp.example.test", 22) in tcp
    assert results["ginger"].stage == "config"  # SFTP_HOST unset
    assert results["approvals"].stage == "build"  # GDE_APPROVAL_LABEL unset

    http = {n for n, r in results.items() if r.ok}
    assert http == {
        "bytes",
        "socrata",
        "checkbook_nyc",
        "open_data",
        "arcgis_feature_server",
        "nycdoc",
        "doe_lcgms",
        "foodbankny",
        "myschools_nyc",
        "usps_locations",
        "usfws_wetlands",
    }
    assert len(requested) == len(http)
    assert "https://data.cityofnewyork.us/api/catalog/v1?limit=1" in requested

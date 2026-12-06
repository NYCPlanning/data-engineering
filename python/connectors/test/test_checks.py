"""Connectivity checks, with the network stubbed: socket calls and requests.get are replaced,
S3 is moto."""

import socket
import time
from pathlib import Path
from unittest.mock import MagicMock

import pytest
import requests

from dcpy.connectors import checks
from dcpy.connectors.checks import CheckResult, CheckStatus
from dcpy.connectors.hybrid_pathed_storage import PathedStorageConnector, StorageType
from dcpy.connectors.registry import ConnectorRegistry, Pull
from dcpy.connectors.s3 import S3Connector
from dcpy.connectors.sftp import SFTPConnector
from dcpy.connectors.web import WebConnector


@pytest.fixture
def net(monkeypatch):
    """A stub network: every host resolves and accepts, every GET answers 200, unless a test
    changes `net.dns`, `net.tcp` or `net.get`."""
    stub = MagicMock()
    stub.dns.return_value = [(None, None, None, None, ("10.0.0.1", 443))]
    stub.tcp.return_value = MagicMock()
    response = MagicMock(status_code=200, reason="OK")
    response.__enter__.return_value = response
    stub.get.return_value = response
    monkeypatch.setattr(checks.socket, "getaddrinfo", stub.dns)
    monkeypatch.setattr(checks.socket, "create_connection", stub.tcp)
    monkeypatch.setattr(checks.requests, "get", stub.get)
    monkeypatch.setattr(checks.requests.utils, "get_environ_proxies", lambda url: {})
    return stub


def _respond(net, code: int, reason: str = ""):
    response = MagicMock(status_code=code, reason=reason)
    response.__enter__.return_value = response
    net.get.return_value = response


def test_check_url_ok(net):
    result = checks.check_url("https://example.test/path", timeout=3)
    assert result.ok and result.stage is None
    assert result.detail == "HTTP 200 OK (10.0.0.1)"
    assert result.latency_ms is not None
    net.tcp.assert_called_once_with(("10.0.0.1", 443), timeout=3)
    assert net.get.call_args.kwargs["allow_redirects"] is False
    assert net.get.call_args.kwargs["stream"] is True


def test_check_url_reports_each_stage(net):
    net.dns.side_effect = socket.gaierror(8, "nodename nor servname provided")
    assert checks.check_url("https://nowhere.test").stage == "dns"

    net.dns.side_effect = None
    net.tcp.side_effect = TimeoutError("timed out")
    tcp = checks.check_url("https://blocked.test")
    assert (tcp.status, tcp.stage) == (CheckStatus.FAIL, "tcp")
    assert "10.0.0.1:443" in tcp.detail

    net.tcp.side_effect = None
    net.get.side_effect = requests.exceptions.SSLError("certificate verify failed")
    assert checks.check_url("https://intercepted.test").stage == "tls"

    net.get.side_effect = requests.exceptions.ReadTimeout("read timed out")
    assert checks.check_url("https://slow.test").stage == "http"


def test_check_url_blocked_status_fails_other_status_is_reachable(net):
    _respond(net, 403, "Forbidden")
    blocked = checks.check_url("https://waf.test")
    assert (blocked.status, blocked.stage) == (CheckStatus.FAIL, "http")
    assert "HTTP 403 Forbidden" in blocked.detail

    _respond(net, 404, "Not Found")
    assert checks.check_url("https://waf.test").ok


def test_check_url_non_http_stops_after_tcp(net):
    result = checks.check_url("sftp://sftp.example.test:2222")
    assert result.ok and result.detail == "TCP 10.0.0.1:2222 open"
    net.get.assert_not_called()
    assert checks.host_port("sftp://h") == ("h", 22)
    assert checks.host_port("http://h/x") == ("h", 80)


def test_check_url_behind_proxy_skips_dns_and_tcp(net, monkeypatch):
    monkeypatch.setattr(
        checks.requests.utils, "get_environ_proxies", lambda url: {"https": "p:3128"}
    )
    result = checks.check_url("https://example.test")
    assert result.ok and "via proxy" in result.detail
    net.dns.assert_not_called()


def test_run_concurrently_catches_errors_and_times_out():
    def boom() -> CheckResult:
        raise RuntimeError("nope")

    def hang() -> CheckResult:
        time.sleep(1)
        return CheckResult(CheckStatus.OK)

    results = checks.run_concurrently(
        {"ok": lambda: CheckResult(CheckStatus.OK), "boom": boom, "hang": hang},
        timeout=0.05,
    )
    assert results["ok"].ok
    assert (results["boom"].stage, results["boom"].detail) == (
        "check",
        "RuntimeError: nope",
    )
    assert results["hang"].stage == "timeout"


class _Plain(Pull):
    conn_type: str = "plain"

    def pull(self, key: str, destination_path: Path, **kwargs) -> dict:
        return {}


class _Http(_Plain):
    conn_type: str = "http"
    CHECK_URLS = ("https://one.test/", "https://two.test/")


def test_default_check_is_not_implemented_or_first_check_url(net):
    assert _Plain().check().status is CheckStatus.NOT_IMPLEMENTED
    assert _Http().check().ok
    assert net.get.call_args.args[0] == "https://one.test/"
    assert WebConnector().check().status is CheckStatus.NOT_IMPLEMENTED


def test_check_connectors_reports_build_failures(net):
    registry = ConnectorRegistry()
    registry.register(_Http())
    registry.register_factory(
        lambda: (_ for _ in ()).throw(KeyError("SECRET")), conn_type="broken"
    )
    by_name = {c.name: c for c in checks.check_connectors(registry)}
    assert by_name["http"].result.ok
    assert by_name["http"].connector_class.endswith("_Http")
    assert (by_name["broken"].result.stage, by_name["broken"].connector_class) == (
        "build",
        "",
    )


def test_local_storage_check(tmp_path):
    def storage(path: Path) -> PathedStorageConnector:
        return PathedStorageConnector.from_storage_kwargs(
            conn_type="local",
            storage_backend=StorageType.LOCAL,
            local_dir=path,
            _validate_root_path=False,
        )

    assert storage(tmp_path).check().detail.endswith("exists")
    missing = storage(tmp_path / "gone").check()
    assert missing.ok and missing.detail.endswith("not found")


@pytest.fixture
def tcp_ok(monkeypatch):
    calls = []

    def fake(host, port, timeout=None):
        calls.append((host, port))
        return None, "10.0.0.1"

    monkeypatch.setattr(checks, "check_tcp", fake)
    return calls


def test_s3_storage_check_lists_one_key(create_buckets, tcp_ok):
    from dcpy.utils import s3

    s3.client().put_object(Bucket="test-recipes", Key="datasets/x/1/a.csv", Body=b"")
    conn = PathedStorageConnector.from_storage_kwargs(
        conn_type="s3",
        storage_backend=StorageType.S3,
        s3_bucket="test-recipes",
        root_folder="datasets",
        _validate_root_path=False,
    )
    result = conn.check()
    assert result.ok and "listed" in result.detail
    assert tcp_ok == [("s3.amazonaws.com", 443)]

    empty = PathedStorageConnector.from_storage_kwargs(
        conn_type="s3",
        storage_backend=StorageType.S3,
        s3_bucket="test-recipes",
        root_folder="nothing_here",
        _validate_root_path=False,
    ).check()
    assert empty.ok and "empty or not found" in empty.detail

    no_bucket = PathedStorageConnector.from_storage_kwargs(
        conn_type="s3",
        storage_backend=StorageType.S3,
        s3_bucket="no-such-bucket",
        _validate_root_path=False,
    ).check()
    assert (no_bucket.status, no_bucket.stage) == (CheckStatus.FAIL, "list")


def test_s3_connector_check(create_buckets, tcp_ok, monkeypatch):
    monkeypatch.setenv("RECIPES_BUCKET", "test-recipes")
    assert S3Connector().check().ok
    assert S3Connector(bucket="no-such-bucket").check().stage == "list"


def test_sftp_check_stages(monkeypatch):
    unset = SFTPConnector(hostname="", username="", port=22)
    assert unset.check().stage == "config"
    assert unset.check_urls() == ()

    conn = SFTPConnector(
        hostname="sftp.test", username="u", port=22, password="pw", conn_type="x"
    )
    assert conn.check_urls() == ("sftp://sftp.test:22",)
    monkeypatch.setattr(
        checks,
        "check_tcp",
        lambda *a, **k: (CheckResult.failed("tcp", "refused"), "10.0.0.1"),
    )
    assert conn.check().stage == "tcp"

    monkeypatch.setattr(checks, "check_tcp", lambda *a, **k: (None, "10.0.0.1"))
    server = MagicMock()
    server.list_directory.return_value = ["a", "b"]
    monkeypatch.setattr(
        type(conn._server), "model_copy", lambda self, update: server, raising=True
    )
    ok = conn.check(timeout=2)
    assert ok.ok and "listed 2 entries" in ok.detail

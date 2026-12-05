"""Connectivity checks: cheap, read-only calls that say whether a connector or host is reachable
from this process, and if not, at which stage it failed (dns, tcp, tls, http, ...).

`check_url` runs the stages for one URL. `run_concurrently` runs many checks at once, each with
a wall-clock limit, so one hung host can't stall the report."""

from __future__ import annotations

import functools
import socket
import time
from collections.abc import Callable, Mapping
from concurrent.futures import ThreadPoolExecutor, wait
from dataclasses import dataclass
from enum import StrEnum
from typing import TYPE_CHECKING, TypeVar
from urllib.parse import urlsplit

import requests

if TYPE_CHECKING:
    from dcpy.connectors.registry import ConnectorRegistry

DEFAULT_TIMEOUT_SECONDS = 10.0
USER_AGENT = "Mozilla/5.0 (Windows NT 10.0; Win64; x64)"
# A response with one of these is what a firewall, proxy or WAF denying us looks like. Any other
# response means DNS, TCP and TLS all worked, even a 404 at a host's root.
BLOCKED_STATUS_CODES = {403, 407, 451}


class CheckStatus(StrEnum):
    OK = "ok"
    FAIL = "fail"
    NOT_IMPLEMENTED = "not implemented"


@dataclass(frozen=True)
class CheckResult:
    status: CheckStatus
    detail: str = ""
    stage: str | None = (
        None  # where it failed: config, build, dns, tcp, tls, http, list, ...
    )
    latency_ms: float | None = None

    @property
    def ok(self) -> bool:
        return self.status is CheckStatus.OK

    @classmethod
    def not_implemented(cls, detail: str = "") -> CheckResult:
        return cls(CheckStatus.NOT_IMPLEMENTED, detail)

    @classmethod
    def failed(
        cls, stage: str, detail: str, latency_ms: float | None = None
    ) -> CheckResult:
        return cls(CheckStatus.FAIL, detail, stage, latency_ms)


def describe_error(e: BaseException) -> str:
    """`ExceptionType: first line of the message`."""
    text = str(e).strip().splitlines()
    return f"{type(e).__name__}: {text[0][:300]}" if text else type(e).__name__


class _Timer:
    def __init__(self):
        self.start = time.perf_counter()

    @property
    def ms(self) -> float:
        return round((time.perf_counter() - self.start) * 1000, 1)


def timed(fn: Callable[[], str], *, stage: str) -> CheckResult:
    """Run `fn`; ok with its return value as detail, or a failure at `stage`."""
    timer = _Timer()
    try:
        detail = fn()
    except Exception as e:
        return CheckResult.failed(stage, describe_error(e), timer.ms)
    return CheckResult(CheckStatus.OK, detail, latency_ms=timer.ms)


def host_port(url: str) -> tuple[str, int]:
    parts = urlsplit(url)
    if not parts.hostname:
        raise ValueError(f"No host in {url!r}")
    default = {"http": 80, "sftp": 22, "ssh": 22}.get(parts.scheme, 443)
    return parts.hostname, parts.port or default


def check_tcp(host: str, port: int, timeout: float = DEFAULT_TIMEOUT_SECONDS):
    """DNS, then a TCP connect. Returns (failure or None, resolved address)."""
    timer = _Timer()
    try:
        addr = str(socket.getaddrinfo(host, port, type=socket.SOCK_STREAM)[0][4][0])
    except OSError as e:
        return CheckResult.failed("dns", describe_error(e), timer.ms), None
    try:
        socket.create_connection((addr, port), timeout=timeout).close()
    except OSError as e:
        return (
            CheckResult.failed("tcp", f"{addr}:{port}: {describe_error(e)}", timer.ms),
            addr,
        )
    return None, addr


def check_url(url: str, timeout: float = DEFAULT_TIMEOUT_SECONDS) -> CheckResult:
    """DNS resolve, TCP connect, then one GET (headers only, no redirects followed). Fails at
    the first stage that does. Behind a proxy (HTTPS_PROXY etc.) the DNS and TCP stages are
    skipped: the proxy does those. A non-HTTP URL (sftp://host:22) stops after TCP."""
    timer = _Timer()
    try:
        host, port = host_port(url)
    except ValueError as e:
        return CheckResult.failed("config", str(e))
    if urlsplit(url).scheme not in ("http", "https"):
        failed, addr = check_tcp(host, port, timeout)
        if failed:
            return failed
        return CheckResult(
            CheckStatus.OK, f"TCP {addr}:{port} open", latency_ms=timer.ms
        )
    via = ""
    if requests.utils.get_environ_proxies(url):
        via = " via proxy"
    else:
        failed, addr = check_tcp(host, port, timeout)
        if failed:
            return failed
        via = f" ({addr})"
    try:
        with requests.get(
            url,
            timeout=timeout,
            stream=True,
            allow_redirects=False,
            headers={"User-Agent": USER_AGENT},
        ) as response:
            code = response.status_code
            reason = response.reason or ""
    except requests.exceptions.SSLError as e:
        return CheckResult.failed("tls", describe_error(e), timer.ms)
    except requests.exceptions.ProxyError as e:
        return CheckResult.failed("proxy", describe_error(e), timer.ms)
    except requests.RequestException as e:
        return CheckResult.failed("http", describe_error(e), timer.ms)
    detail = f"HTTP {code} {reason}".strip() + via
    if code in BLOCKED_STATUS_CODES:
        return CheckResult.failed("http", detail, timer.ms)
    return CheckResult(CheckStatus.OK, detail, latency_ms=timer.ms)


_K = TypeVar("_K")


def run_concurrently(
    checks: Mapping[_K, Callable[[], CheckResult]],
    *,
    timeout: float = DEFAULT_TIMEOUT_SECONDS,
    max_workers: int = 16,
) -> dict[_K, CheckResult]:
    """Run every check at once. One that raises fails at stage "check"; one still running after
    3x `timeout` (a check may take a timeout per stage) fails at stage "timeout"."""
    if not checks:
        return {}

    def guarded(fn: Callable[[], CheckResult]) -> CheckResult:
        timer = _Timer()
        try:
            return fn()
        except Exception as e:
            return CheckResult.failed("check", describe_error(e), timer.ms)

    pool = ThreadPoolExecutor(max_workers=min(max_workers, len(checks)))
    futures = {key: pool.submit(guarded, fn) for key, fn in checks.items()}
    wait(futures.values(), timeout=timeout * 3)
    # don't wait on a hung check: its thread is abandoned
    pool.shutdown(wait=False, cancel_futures=True)
    return {
        key: future.result()
        if future.done()
        else CheckResult.failed("timeout", f"no answer after {timeout * 3:.0f}s")
        for key, future in futures.items()
    }


@dataclass(frozen=True)
class ConnectorCheck:
    name: str
    connector_class: str
    result: CheckResult


def check_connectors(
    registry: ConnectorRegistry,
    names: list[str] | None = None,
    *,
    timeout: float = DEFAULT_TIMEOUT_SECONDS,
) -> list[ConnectorCheck]:
    """`check()` every registered connector (or `names`), concurrently. One that fails to build
    fails at stage "build"."""
    classes: dict[str, str] = {}
    calls: dict[str, Callable[[], CheckResult]] = {}
    built: dict[str, CheckResult] = {}
    for name in names if names is not None else registry.list_registered():
        try:
            conn = registry[name]
        except Exception as e:
            classes[name] = ""
            built[name] = CheckResult.failed("build", describe_error(e))
            continue
        classes[name] = f"{type(conn).__module__}.{type(conn).__qualname__}"
        calls[name] = functools.partial(conn.check, timeout=timeout)
    results = {**built, **run_concurrently(calls, timeout=timeout)}
    return [ConnectorCheck(name, classes[name], results[name]) for name in classes]


def root_url(url: str) -> str:
    """`scheme://host[:port]/` of a URL."""
    parts = urlsplit(url)
    return f"{parts.scheme}://{parts.netloc}/"

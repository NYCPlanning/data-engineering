"""Health report for dcpy's config and connectors, styled like `flutter doctor`: one line per
section, with sub-lines for problems (and, verbose, for everything).

Generic: the sections here know about setup functions and a ConnectorRegistry, nothing
DCP-specific. `dcpy doctor` (dcpy-lifecycle) assembles them with other packages' sections."""

from __future__ import annotations

import os
from collections.abc import Sequence
from dataclasses import dataclass, field
from enum import Enum
from typing import Any

from dcpy.connectors.checks import CheckResult, CheckStatus, ConnectorCheck
from dcpy.connectors.registry import ConnectorRegistry
from dcpy.utils import s3


class Status(Enum):
    OK = "✓"
    WARN = "!"
    FAIL = "✗"


@dataclass
class Line:
    """A sub-line. Problems always show; info lines only with verbose."""

    text: str
    status: Status | None = None  # None: info

    def render(self) -> str:
        mark = self.status.value if self.status else "•"
        return f"    {mark} {self.text}"


@dataclass
class Section:
    name: str
    summary: str = ""
    lines: list[Line] = field(default_factory=list)

    @property
    def status(self) -> Status:
        statuses = {line.status for line in self.lines}
        if Status.FAIL in statuses:
            return Status.FAIL
        if Status.WARN in statuses:
            return Status.WARN
        return Status.OK

    def info(self, text: str):
        self.lines.append(Line(text))

    def warn(self, text: str):
        self.lines.append(Line(text, Status.WARN))

    def fail(self, text: str):
        self.lines.append(Line(text, Status.FAIL))

    def render(self, verbose: bool = False) -> str:
        head = f"[{self.status.value}] {self.name}"
        if self.summary:
            head += f" ({self.summary})"
        shown = [line for line in self.lines if verbose or line.status is not None]
        return "\n".join([head, *(line.render() for line in shown)])


def render(sections: list[Section], verbose: bool = False) -> str:
    body = "\n".join(section.render(verbose) for section in sections)
    problems = [s for s in sections if s.status is not Status.OK]
    if problems:
        summary = f"! Doctor found issues in {len(problems)} section{'s' if len(problems) > 1 else ''}."
    else:
        summary = "• No issues found!"
    return f"{body}\n\n{summary}"


def exit_code(sections: list[Section]) -> int:
    return 1 if any(s.status is Status.FAIL for s in sections) else 0


SECRET_MARKERS = ("key", "secret", "password", "token")


def _is_secret(name: str) -> bool:
    return any(marker in name.lower() for marker in SECRET_MARKERS)


def mask_secrets(value: Any) -> Any:
    """Replace the value of any key containing key/secret/password/token, at any depth."""
    if isinstance(value, dict):
        return {
            k: ("****" if v not in (None, "") else v)
            if _is_secret(str(k))
            else mask_secrets(v)
            for k, v in value.items()
        }
    if isinstance(value, list):
        return [mask_secrets(v) for v in value]
    return value


def _first_line(e: BaseException) -> str:
    text = str(e).strip().splitlines()
    return f"{type(e).__name__}: {text[0]}" if text else type(e).__name__


def setup_section(ran: Sequence[str], hint: str = "") -> Section:
    """The setup functions that registered this process's connectors (and the rest), in the
    order they ran; the default S3 endpoint and its denylist. Nothing ran: a warning, with
    `hint` (where to find a setup)."""
    section = Section("Setup")
    if ran:
        section.summary = " + ".join(ran)
    else:
        section.warn(
            "no setup ran: only base registrations" + (f". {hint}" if hint else "")
        )

    endpoint = os.environ.get(s3.ENDPOINT_ENV_VAR)
    denylist = os.environ.get(s3.ENDPOINT_DENYLIST_ENV_VAR, "")
    section.info(f"{s3.ENDPOINT_DENYLIST_ENV_VAR}={denylist or '(unset)'}")
    if not endpoint:
        section.warn(
            f"{s3.ENDPOINT_ENV_VAR} isn't set: connectors without their own endpoint can't reach S3"
        )
    else:
        try:
            s3.resolve_endpoint(endpoint)
            section.info(f"{s3.ENDPOINT_ENV_VAR}={endpoint}")
        except s3.S3ConfigError as e:
            section.fail(str(e))
    return section


def connectors_section(registry: ConnectorRegistry) -> Section:
    """Builds every registered connector; a failure names its cause (e.g. a missing env var).
    No network calls: `connectivity_section` makes those."""
    section = Section("Connectors")
    names = registry.list_registered()
    built = 0
    for name in names:
        registration = registry.registration(name)
        origin = (
            f" from {registration.origin}"
            if registration and registration.origin
            else ""
        )
        try:
            conn = registry[name]
        except Exception as e:
            section.fail(f"{name}: {_first_line(e)}")
            continue
        built += 1
        detail = f"{name}: {type(conn).__module__}.{type(conn).__qualname__}{origin}"
        kwargs = registration.resolved_kwargs() if registration else {}
        if kwargs.get("s3_denylist_exempt") is True:
            detail += f" (exempt from {s3.ENDPOINT_DENYLIST_ENV_VAR})"
        if kwargs:
            detail += "\n        " + ", ".join(
                f"{k}={v!r}" for k, v in mask_secrets(kwargs).items()
            )
        section.info(detail)
    section.summary = f"{built} of {len(names)} build"
    if not names:
        section.warn("none registered")
    return section


def _result_text(result: CheckResult) -> str:
    latency = f", {result.latency_ms:.0f} ms" if result.latency_ms is not None else ""
    if result.status is CheckStatus.FAIL:
        return f"failed at {result.stage}{latency}: {result.detail}"
    return f"{result.status.value}{latency}" + (
        f": {result.detail}" if result.detail else ""
    )


def connectivity_section(
    connector_checks: list[ConnectorCheck],
    host_checks: list[tuple[str, list[str], CheckResult]] | None = None,
) -> Section:
    """Each connector's `check()`, then each external host (`host:port`, what uses it, result).
    Failures say the stage they failed at (dns, tcp, tls, http, list, ...)."""
    section = Section("Connectivity")
    counts: dict[str, int] = {}
    for check in connector_checks:
        text = f"connector {check.name}: {_result_text(check.result)}"
        if check.result.status is CheckStatus.FAIL:
            section.fail(text)
        else:
            section.info(text)
        counts[check.result.status.value] = counts.get(check.result.status.value, 0) + 1
    summary = [f"connectors: {', '.join(f'{n} {s}' for s, n in counts.items())}"]
    if host_checks is not None:
        failed = 0
        for host, used_by, result in host_checks:
            users = ", ".join(used_by[:3]) + (
                f" +{len(used_by) - 3} more" if len(used_by) > 3 else ""
            )
            text = f"host {host}: {_result_text(result)} (used by {users or 'nothing'})"
            if result.status is CheckStatus.FAIL:
                failed += 1
                section.fail(text)
            else:
                section.info(text)
        summary.append(f"hosts: {len(host_checks) - failed} ok, {failed} failed")
    section.summary = "; ".join(summary)
    return section

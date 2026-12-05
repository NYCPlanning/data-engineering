"""Health report for dcpy's config and connectors, styled like `flutter doctor`: one line per
section, with sub-lines for problems (and, verbose, for everything).

Generic: the sections here know about DCPY_CONFIG and a ConnectorRegistry, nothing DCP-specific.
`dcpy doctor` (dcpy-lifecycle) assembles them with other packages' sections."""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from enum import Enum
from pathlib import Path
from typing import Any

from dcpy.connectors.hybrid_pathed_storage import PathedStorageConnector
from dcpy.connectors.registry import (
    DCPY_CONFIG_ENV_VAR,
    ConnectorConfigError,
    ConnectorRegistry,
    config_paths_from_env,
    interpolate,
    load_connector_specs,
    unclaimed_config_sections,
)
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


def config_section() -> Section:
    """DCPY_CONFIG and each of its files; the default S3 endpoint and its denylist."""
    section = Section("Config")
    value = os.environ.get(DCPY_CONFIG_ENV_VAR)
    paths = config_paths_from_env()
    if not paths:
        section.fail(f"{DCPY_CONFIG_ENV_VAR} isn't set: no connectors are registered")
    else:
        section.summary = (
            f"{DCPY_CONFIG_ENV_VAR}: {len(paths)} file{'s' if len(paths) > 1 else ''}"
        )
        section.info(f"{DCPY_CONFIG_ENV_VAR}={value}")
    for path in paths:
        if not Path(path).is_file():
            section.fail(f"{path}: not found")
            continue
        try:
            specs = load_connector_specs([path])
        except ConnectorConfigError as e:
            section.fail(str(e))
            continue
        section.info(f"{path}: {len(specs)} connectors")
        for name in unclaimed_config_sections(path):
            section.warn(
                f"{path}: section {name!r} isn't read by any loaded package (a typo?); it's ignored"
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


def _display_path(path: Path) -> str:
    """Relative to the working directory when it's under it."""
    try:
        return str(Path(path).resolve().relative_to(Path.cwd()))
    except ValueError:
        return str(path)


def _resolved_kwargs(kwargs: dict) -> str:
    """Each kwarg with env vars filled in (or the raw value, where a var is missing), masked."""
    out = {}
    for k, v in kwargs.items():
        try:
            out[k] = interpolate(v, os.environ)
        except ConnectorConfigError:
            out[k] = v
    return ", ".join(f"{k}={v!r}" for k, v in mask_secrets(out).items())


def _check_reachable(conn: Any) -> str | None:
    """One cheap call: does the root of the connector's storage exist? None if it has no
    fixed storage location to check."""
    storage = conn if isinstance(conn, PathedStorageConnector) else None
    if storage is None and isinstance(
        getattr(conn, "storage", None), PathedStorageConnector
    ):
        storage = conn.storage
    if storage is None:
        return None
    root = storage.storage.root_path
    return f"{root} exists" if root.exists() else f"{root} not found"


def connectors_section(
    registry: ConnectorRegistry, *, network: bool = False
) -> Section:
    """Builds every registered connector; a failure names its cause (e.g. a missing env var).
    With `network`, one call per storage connector to check its root is reachable."""
    section = Section("Connectors")
    names = registry.list_registered()
    built = 0
    for name in names:
        spec = registry.config_spec(name)
        origin = f" from {_display_path(spec.source)}" if spec and spec.source else ""
        try:
            conn = registry[name]
        except Exception as e:
            section.fail(f"{name}: {_first_line(e)}")
            continue
        built += 1
        detail = f"{name}: {type(conn).__module__}.{type(conn).__qualname__}{origin}"
        if spec and spec.kwargs.get("s3_denylist_exempt") is True:
            detail += f" (exempt from {s3.ENDPOINT_DENYLIST_ENV_VAR})"
        if spec and spec.kwargs:
            detail += f"\n        {_resolved_kwargs(spec.kwargs)}"
        section.info(detail)
        if network:
            try:
                result = _check_reachable(conn)
            except Exception as e:
                section.fail(f"{name}: unreachable: {_first_line(e)}")
                continue
            if result is None:
                continue
            if result.endswith("not found"):
                section.warn(f"{name}: {result}")
            else:
                section.info(f"{name}: reachable, {result}")
    section.summary = f"{built} of {len(names)} build"
    if network:
        section.summary += ", network checked"
    if not names:
        section.warn("none registered")
    return section

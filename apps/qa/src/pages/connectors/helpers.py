"""Tables for the Connectors page: the registered connectors, the external hosts our ingest
templates and destinations reach, and the results of checking both. The checks themselves are
dcpy's (connector `check()`, `dcpy.lifecycle.connectivity`), the same `dcpy doctor --network`
runs."""

import pandas as pd

from dcpy.connectors import checks
from dcpy.connectors.registry import ConnectorRegistry
from dcpy.lifecycle import connectivity

RESULT_COLUMNS = ["kind", "name", "status", "stage", "latency_ms", "detail", "used_by"]


def connectors_frame(registry: ConnectorRegistry) -> pd.DataFrame:
    """Name and class of each registered connector. Builds them (no network calls)."""
    rows = []
    for name in registry.list_registered():
        try:
            conn = registry[name]
            cls = f"{type(conn).__module__}.{type(conn).__qualname__}"
        except Exception as e:
            cls = f"(failed to build: {checks.describe_error(e)})"
        rows.append({"name": name, "class": cls})
    return pd.DataFrame(rows, columns=["name", "class"])


def hosts_frame(hosts: list[connectivity.SourceHost]) -> pd.DataFrame:
    return pd.DataFrame(
        [
            {
                "host": h.host,
                "port": h.port,
                "templates": len(h.templates),
                "destinations": len(h.destinations),
                "used_by": ", ".join(h.used_by),
            }
            for h in hosts
        ],
        columns=["host", "port", "templates", "destinations", "used_by"],
    )


def _row(kind: str, name: str, result: checks.CheckResult, used_by: str) -> dict:
    return {
        "kind": kind,
        "name": name,
        "status": result.status.value,
        "stage": result.stage or "",
        "latency_ms": result.latency_ms,
        "detail": result.detail,
        "used_by": used_by,
    }


def results_frame(
    connector_checks: list[checks.ConnectorCheck],
    host_checks: list[tuple[connectivity.SourceHost, checks.CheckResult]],
) -> pd.DataFrame:
    rows = [
        _row("connector", c.name, c.result, c.connector_class) for c in connector_checks
    ]
    rows += [
        _row("host", f"{h.host}:{h.port}", result, ", ".join(h.used_by))
        for h, result in host_checks
    ]
    return pd.DataFrame(rows, columns=RESULT_COLUMNS)


def run_checks(
    registry: ConnectorRegistry,
    hosts: list[connectivity.SourceHost],
    timeout: float = checks.DEFAULT_TIMEOUT_SECONDS,
) -> pd.DataFrame:
    return results_frame(
        checks.check_connectors(registry, timeout=timeout),
        connectivity.check_source_hosts(hosts, timeout=timeout),
    )


def failures_csv(results: pd.DataFrame) -> str:
    return results[results["status"] == checks.CheckStatus.FAIL.value].to_csv(
        index=False
    )

"""Per-node dbt results for a build's metadata: status and timing of every model, test and seed
the build's commands ran, however many times they invoked dbt.

A build's commands run with dbt's file log in JSON (`log_env`), in a folder of the build's own;
`read` collects the NodeFinished events from it. dbt reads these settings from the environment,
both in a subprocess and in process (dbtRunner), so products don't change how they call dbt."""

import json
import shutil
from datetime import datetime
from pathlib import Path

from dcpy.lifecycle import config
from dcpy.lifecycle.builds.models import DbtNodeResult
from dcpy.utils.logging import logger

LOG_FILE = "dbt.log"


def log_dir(product: str, build_name: str) -> Path:
    """Where a build's dbt log goes: outside its output, so it isn't uploaded with it."""
    return (
        config.local_data_path_for_stage("builds") / "dbt_logs" / product / build_name
    )


def target_dir(product: str, build_name: str) -> Path:
    """Where a build's dbt target goes (DBT_TARGET_PATH): outside its output too. Export zips
    it into the output as diagnostics/dbt.zip."""
    return (
        config.local_data_path_for_stage("builds") / "dbt_target" / product / build_name
    )


def log_env(product: str, build_name: str) -> dict[str, str]:
    """Environment for a build's commands: dbt's file log as JSON, in a fresh folder."""
    path = log_dir(product, build_name)
    shutil.rmtree(path, ignore_errors=True)
    path.mkdir(parents=True, exist_ok=True)
    return {"DBT_LOG_PATH": str(path), "DBT_LOG_FORMAT_FILE": "json"}


def _time(value: str | None) -> datetime | None:
    if not value:
        return None
    try:
        return datetime.fromisoformat(value)
    except ValueError:
        return None


def parse_line(line: str) -> DbtNodeResult | None:
    """A NodeFinished event of dbt's JSON log as a result, or None for any other line."""
    try:
        event = json.loads(line)
    except ValueError:
        return None
    if (
        not isinstance(event, dict)
        or event.get("info", {}).get("name") != "NodeFinished"
    ):
        return None
    data = event.get("data", {})
    node = data.get("node_info", {})
    run_result = data.get("run_result", {})
    if not node.get("unique_id"):
        return None
    seconds = run_result.get("execution_time")
    return DbtNodeResult(
        unique_id=node["unique_id"],
        resource_type=node.get("resource_type"),
        status=run_result.get("status") or node.get("node_status") or "unknown",
        started_at=_time(node.get("node_started_at")),
        finished_at=_time(node.get("node_finished_at")),
        seconds=round(float(seconds), 3) if seconds is not None else None,
    )


def read(path: Path) -> list[DbtNodeResult]:
    """Every node dbt finished, in order, from a JSON log folder (or file). Empty when dbt
    didn't run."""
    log = path / LOG_FILE if path.is_dir() else path
    if not log.is_file():
        return []
    results = []
    with open(log, encoding="utf-8", errors="replace") as f:
        for line in f:
            if result := parse_line(line):
                results.append(result)
    return results


def read_for_build(product: str, build_name: str) -> list[DbtNodeResult] | None:
    """A build's dbt results, or None when its commands didn't run dbt."""
    results = read(log_dir(product, build_name))
    logger.info(f"dbt ran {len(results)} node(s)")
    return results or None

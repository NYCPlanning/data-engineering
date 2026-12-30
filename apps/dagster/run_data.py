"""Each run's lifecycle data in a dir of its own, deleted once the run is over
(dcpy.lifecycle.run_dirs). On only when DCPY_LIFECYCLE_RUNS_DIR is set, as on the runner.

- `use_run_dir(context)`: every op that runs lifecycle code calls it first. Each op runs in its
  own process, and its stages hand files to each other (plan's lock file, load's and transform's
  outputs), so the dir is per run, not per op: named after the run, or for a re-execution after
  the run it re-executes (its root), so it finds that run's files while they're there.
- `lifecycle_run_dirs`: a sensor that deletes the dirs of runs that are over. Sensors run in the
  code server, on the runner, where the dirs are. It sweeps every dir each tick, so a dir left by
  a run that failed, was canceled or died with the container goes on the next tick, as do dirs
  of runs whose run went missing (deleted, or never recorded) once they're an hour old. A dir
  whose last run failed is kept for DAGSTER_RUN_DIR_KEEP_FAILED_SECONDS (default 0; the runner's
  entrypoint sets 6 hours), so a failed build can be re-executed from the failed op, which reads
  the earlier ops' files, unless another run has started since (use_run_dir). After that, launch
  the build again.

The input cache is shared by every run, outside the run dirs, and pruned by dcpy before each load
(dcpy.lifecycle.input_cache). A run's first op also deletes the dirs of other runs that are over,
failed ones included, whatever the keep window: disk for a new run comes first. Jobs that attach
`log_disk_on_success`/`log_disk_on_failure` log the run dir's size and the free disk after each op.
"""

import os
import time

from dagster import (
    DagsterInstance,
    DagsterRunStatus,
    DefaultSensorStatus,
    HookContext,
    OpExecutionContext,
    RunsFilter,
    SensorEvaluationContext,
    SkipReason,
    failure_hook,
    sensor,
    success_hook,
)
from dagster._core.storage.tags import ROOT_RUN_ID_TAG
from dagster_utils import sensor_interval_seconds
from dcpy.lifecycle import run_dirs

SENSOR = "lifecycle_run_dirs"
KEEP_FAILED_ENV_VAR = "DAGSTER_RUN_DIR_KEEP_FAILED_SECONDS"
# A dir no recorded run claims is deleted once it's this old.
UNKNOWN_RUN_GRACE_SECONDS = 3600
_OVER = {DagsterRunStatus.SUCCESS, DagsterRunStatus.FAILURE, DagsterRunStatus.CANCELED}


def use_run_dir(context: OpExecutionContext) -> None:
    """Point this op's process at its run's lifecycle data dir, when runs have their own. A
    run's first op also deletes the dirs of other runs that are over, failed ones included, so
    their disk is free for this run."""
    key = context.dagster_run.root_run_id or context.run_id
    root = run_dirs.runs_dir()
    first = root is not None and not (root / key).exists()
    path = run_dirs.use(key)
    if path:
        context.log.debug(f"Lifecycle data dir: {path}")
    if first:
        for other, why in sweep(context.instance, keep_failed=0, skip={key}).items():
            context.log.info(f"Deleted the lifecycle data dir of run {other} ({why})")


def _log_disk(context: HookContext) -> None:
    run = context.instance.get_run_by_id(context.run_id)
    key = (run and run.root_run_id) or context.run_id
    if report := run_dirs.disk_report(key):
        context.log.info(report)


@success_hook
def log_disk_on_success(context: HookContext) -> None:
    _log_disk(context)


@failure_hook
def log_disk_on_failure(context: HookContext) -> None:
    _log_disk(context)


def _keep_failed_seconds() -> float:
    return float(os.environ.get(KEEP_FAILED_ENV_VAR) or 0)


def _removable(
    instance: DagsterInstance, key: str, mtime: float, now: float, keep_failed: float
) -> str | None:
    """Why the dir of run `key` (and of its re-executions) can go, or None if it stays."""
    records = [
        *instance.get_run_records(RunsFilter(run_ids=[key])),
        *instance.get_run_records(RunsFilter(tags={ROOT_RUN_ID_TAG: key})),
    ]
    if not records:
        if now - mtime >= UNKNOWN_RUN_GRACE_SECONDS:
            return "no run recorded"
        return None
    if any(r.dagster_run.status not in _OVER for r in records):
        return None
    last = max(records, key=lambda r: r.create_timestamp)
    status = last.dagster_run.status
    if status == DagsterRunStatus.SUCCESS:
        return "succeeded"
    ended = last.end_time or last.update_timestamp.timestamp()
    if now - ended >= keep_failed:
        return status.value.lower()
    return None


def sweep(
    instance: DagsterInstance,
    now: float | None = None,
    keep_failed: float | None = None,
    skip: frozenset[str] | set[str] = frozenset(),
) -> dict[str, str]:
    """Delete the run dirs of runs that are over, except those of `skip`; failed runs' too
    once `keep_failed` seconds (default the env var) have passed. Returns {run key: why}."""
    now = time.time() if now is None else now
    if keep_failed is None:
        keep_failed = _keep_failed_seconds()
    removed = {}
    for key, path in run_dirs.run_dirs().items():
        if key in skip:
            continue
        try:
            mtime = path.stat().st_mtime
        except FileNotFoundError:
            continue
        why = _removable(instance, key, mtime, now, keep_failed)
        if why and run_dirs.remove(key):
            removed[key] = why
    return removed


@sensor(
    name=SENSOR,
    minimum_interval_seconds=sensor_interval_seconds(),
    default_status=DefaultSensorStatus.RUNNING,
    description="Deletes each run's lifecycle data dir once the run is over "
    "(DCPY_LIFECYCLE_RUNS_DIR).",
)
def lifecycle_run_dirs(context: SensorEvaluationContext):
    if run_dirs.runs_dir() is None:
        return SkipReason(f"{run_dirs.RUNS_DIR_ENV} isn't set: runs share the data dir")
    removed = sweep(context.instance)
    for key, why in removed.items():
        context.log.info(f"Deleted the lifecycle data dir of run {key} ({why})")
    left = len(run_dirs.run_dirs())
    return SkipReason(f"Deleted {len(removed)} run dir(s); {left} left")

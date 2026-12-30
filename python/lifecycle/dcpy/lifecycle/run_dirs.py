"""A data dir of its own for each run of an orchestrator, so a run's files go when it ends.

With DCPY_LIFECYCLE_RUNS_DIR set, `use(run_key)` points the process at
`<DCPY_LIFECYCLE_RUNS_DIR>/<run_key>` (see config.set_data_dir). Every process of a run calls it
with the same key, so stages that hand files to each other (plan, load, transform, package,
upload) find them. The input cache stays outside: unless DCPY_LIFECYCLE_CACHE_DIR is set, `use`
sets it to the cache folder of the data dir the process started with, so cached datasets outlive
the run.

Deciding when a run has ended is the orchestrator's: it lists the run dirs (`run_dirs`) and
`remove`s those whose run is over. Unset, nothing changes: every run shares the data dir.
"""

import os
import shutil
import uuid
from pathlib import Path

from dcpy.lifecycle import config
from dcpy.utils.logging import logger

RUNS_DIR_ENV = "DCPY_LIFECYCLE_RUNS_DIR"


def runs_dir() -> Path | None:
    value = os.environ.get(RUNS_DIR_ENV)
    return Path(value) if value else None


def _checked_key(run_key: str) -> str:
    if not run_key or run_key.startswith(".") or "/" in run_key or "\\" in run_key:
        raise ValueError(f"Not a run key: {run_key!r}")
    return run_key


def use(run_key: str) -> Path | None:
    """Point this process (and its subprocesses) at the run's own data dir and return it, or
    return None when DCPY_LIFECYCLE_RUNS_DIR isn't set."""
    root = runs_dir()
    if root is None:
        return None
    if not os.environ.get(config.CACHE_DIR_ENV):
        # Still the data dir the process started with (or the run's, on a second call, by
        # which time this is set).
        os.environ[config.CACHE_DIR_ENV] = str(config.input_cache_dir())
    path = root / _checked_key(run_key)
    path.mkdir(parents=True, exist_ok=True)
    if Path(config.CONF["local_data_path"]) != path:
        logger.info(f"Lifecycle data for this run goes in {path}")
        config.set_data_dir(path)
    return path


def run_dirs() -> dict[str, Path]:
    """{run key: its dir} under DCPY_LIFECYCLE_RUNS_DIR; empty when it's unset or missing."""
    root = runs_dir()
    if root is None or not root.is_dir():
        return {}
    return {
        p.name: p for p in root.iterdir() if p.is_dir() and not p.name.startswith(".")
    }


def remove(run_key: str) -> bool:
    """Delete a run's dir. Renamed aside first, so it's gone at once for anything looking for
    it, then deleted. False if it wasn't there."""
    root = runs_dir()
    if root is None:
        return False
    path = root / _checked_key(run_key)
    doomed = root / f".{run_key}.deleting-{uuid.uuid4().hex[:8]}"
    try:
        path.rename(doomed)
    except FileNotFoundError:
        return False
    shutil.rmtree(doomed, ignore_errors=True)
    # Left by a remove that was interrupted
    for stale in root.glob(".*.deleting-*"):
        shutil.rmtree(stale, ignore_errors=True)
    return True


def _size(path: Path) -> int:
    total = 0
    for root, _, files in os.walk(path):
        for name in files:
            try:
                total += os.lstat(os.path.join(root, name)).st_size
            except FileNotFoundError:
                continue
    return total


def disk_report(run_key: str) -> str | None:
    """The run dir's size and the disk's free space, for a log line; None without a runs dir."""
    root = runs_dir()
    if root is None:
        return None
    path = root / _checked_key(run_key)
    existing = next(p for p in (root, *root.parents) if p.exists())
    free = shutil.disk_usage(existing).free
    return (
        f"Disk: run dir {path} is {_size(path) / 1024**3:.2f} GiB, "
        f"{free / 1024**3:.2f} GiB free"
    )

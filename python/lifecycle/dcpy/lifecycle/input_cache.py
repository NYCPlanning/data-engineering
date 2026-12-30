"""The datasets builds pull, kept between builds and pruned least recently used first.

The cache (config.input_cache_dir) holds one folder per dataset version, `<id>/<version>/`:
the pulled file and anything made from it next to it, e.g. an unzipped gdb. Versions are
immutable, so a later build reuses the folder (dcpy.connectors.ingest_datastore).

Pruning is on when DCPY_LIFECYCLE_CACHE_DIR or DCPY_LIFECYCLE_CACHE_MAX_GIB is set; the cap
defaults to 3 GiB. Before a load, `prepare` marks the versions the build needs as used (the
folder's mtime), then deletes the least recently used others until the cache is under the cap.
A dataset not in the cache yet is pulled into the run's own folder first (`settle`): after the
load it moves into the cache, unless it's bigger than DCPY_LIFECYCLE_CACHE_MAX_ENTRY_GIB
(default a quarter of the cap), when it's deleted instead, so one large input never takes the
cache's room or outlives the load.

It never deletes:
- a version the build needs,
- a version used within DCPY_LIFECYCLE_CACHE_IN_USE_SECONDS (default an hour), which another
  build running at the same time may be reading,
- a version with a download or unzip in flight (a `*.partial` written to within that time).
Those can keep the cache over its cap; it's logged. A deleted folder is renamed aside first, so
a build looking for it sees it gone and pulls again, never half a folder.
"""

import os
import shutil
import time
import uuid
from collections.abc import Iterable
from dataclasses import dataclass
from pathlib import Path

from dcpy.lifecycle import config
from dcpy.utils.logging import logger

MAX_GIB_ENV = "DCPY_LIFECYCLE_CACHE_MAX_GIB"
DEFAULT_MAX_GIB = 3.0
MAX_ENTRY_GIB_ENV = "DCPY_LIFECYCLE_CACHE_MAX_ENTRY_GIB"
IN_USE_SECONDS_ENV = "DCPY_LIFECYCLE_CACHE_IN_USE_SECONDS"
DEFAULT_IN_USE_SECONDS = 3600
PARTIAL_SUFFIX = ".partial"
_DELETING = ".deleting-"


def max_bytes() -> int | None:
    """The cap, or None when pruning is off (neither env var set)."""
    gib = os.environ.get(MAX_GIB_ENV)
    if not gib and not os.environ.get(config.CACHE_DIR_ENV):
        return None
    return int(float(gib or DEFAULT_MAX_GIB) * 1024**3)


def max_entry_bytes() -> int | None:
    """The size above which an input isn't kept in the cache, or None when pruning is off."""
    cap = max_bytes()
    if cap is None:
        return None
    gib = os.environ.get(MAX_ENTRY_GIB_ENV)
    return int(float(gib) * 1024**3) if gib else cap // 4


def in_use_seconds() -> float:
    return float(os.environ.get(IN_USE_SECONDS_ENV) or DEFAULT_IN_USE_SECONDS)


def entry(cache_dir: Path, path: Path) -> Path:
    """The cache entry (`<id>/<version>/`) a path under the cache belongs to."""
    parts = path.relative_to(cache_dir).parts
    return cache_dir.joinpath(*parts[:2])


@dataclass
class Entry:
    path: Path
    size: int
    last_used: float  # the folder's mtime
    newest_partial: float | None  # mtime of its newest *.partial, if any


def _scan(path: Path) -> tuple[int, float | None]:
    """(bytes, newest *.partial mtime) under path, tolerating files deleted meanwhile."""
    size, newest_partial = 0, None
    stack = [path]
    while stack:
        try:
            with os.scandir(stack.pop()) as it:
                for e in it:
                    try:
                        st = e.stat(follow_symlinks=False)
                        if e.name.endswith(PARTIAL_SUFFIX):
                            newest_partial = max(newest_partial or 0, st.st_mtime)
                        if e.is_dir(follow_symlinks=False):
                            stack.append(Path(e.path))
                        else:
                            size += st.st_size
                    except FileNotFoundError:
                        continue
        except (FileNotFoundError, NotADirectoryError):
            continue
    return size, newest_partial


def entries(cache_dir: Path) -> list[Entry]:
    """Every `<id>/<version>` in the cache. A file directly under `<id>/` counts as one."""
    found: list[Entry] = []
    if not cache_dir.is_dir():
        return found
    for key in cache_dir.iterdir():
        if not key.is_dir():
            continue
        for p in key.iterdir():
            if _DELETING in p.name:
                shutil.rmtree(p, ignore_errors=True)  # left by an interrupted delete
                continue
            try:
                last_used = p.stat().st_mtime
            except FileNotFoundError:
                continue
            if p.is_dir():
                size, newest_partial = _scan(p)
            else:
                size = p.stat().st_size if p.exists() else 0
                newest_partial = last_used if p.name.endswith(PARTIAL_SUFFIX) else None
            found.append(Entry(p, size, last_used, newest_partial))
    return found


def touch(paths: Iterable[Path]) -> None:
    """Mark cache entries as just used."""
    for p in paths:
        try:
            os.utime(p)
        except FileNotFoundError:
            pass


def _delete(path: Path) -> None:
    doomed = path.with_name(f".{path.name}{_DELETING}{uuid.uuid4().hex[:8]}")
    try:
        path.rename(doomed)
    except FileNotFoundError:
        return
    if doomed.is_dir():
        shutil.rmtree(doomed, ignore_errors=True)
    else:
        doomed.unlink(missing_ok=True)


def prune(
    cache_dir: Path,
    cap: int,
    keep: Iterable[Path] = (),
    *,
    in_use: float = DEFAULT_IN_USE_SECONDS,
    now: float | None = None,
) -> list[Path]:
    """Delete least recently used entries until the cache is under `cap` bytes, sparing those
    in `keep` and any used, or with a `*.partial` written, within `in_use` seconds. Returns
    the entries deleted."""
    now = time.time() if now is None else now
    kept = {Path(p) for p in keep}
    found = entries(cache_dir)
    total = sum(e.size for e in found)
    deleted: list[Path] = []
    for e in sorted(found, key=lambda e: e.last_used):
        if total <= cap:
            break
        recent = max(e.last_used, e.newest_partial or 0)
        if e.path in kept or now - recent < in_use:
            continue
        _delete(e.path)
        deleted.append(e.path)
        total -= e.size
        logger.info(f"Input cache: deleted {e.path} ({e.size / 1024**2:.0f} MiB)")
    if total > cap:
        logger.warning(
            f"Input cache {cache_dir} is {total / 1024**3:.2f} GiB, over its cap of "
            f"{cap / 1024**3:.2f} GiB: the rest is needed by this build, or in use"
        )
    return deleted


def prepare(cache_dir: Path, needed: Iterable[Path]) -> list[Path]:
    """Before a build pulls its inputs: mark the entries it needs as used and, when pruning is
    on, prune the others down to the cap. Returns the entries deleted."""
    needed = list(needed)
    touch(needed)
    cap = max_bytes()
    if cap is None:
        return []
    return prune(cache_dir, cap, needed, in_use=in_use_seconds())


def settle(staged: Path, cached: Path, limit: int) -> bool:
    """After a load from `staged` (a dataset pulled into the run's folder): move it to `cached`
    when it's within `limit` bytes, else delete it. Returns whether it was kept."""
    size, _ = _scan(staged)
    keep = size <= limit
    if keep and not cached.exists():
        cached.parent.mkdir(parents=True, exist_ok=True)
        try:
            staged.rename(cached)
            return True
        except OSError:
            logger.warning(f"Input cache: couldn't move {staged} to {cached}")
    shutil.rmtree(staged, ignore_errors=True)
    if not keep:
        logger.info(
            f"Input cache: {cached.name} is {size / 1024**3:.2f} GiB, over the "
            f"{limit / 1024**3:.2f} GiB an entry may take: not kept after the load"
        )
    return keep and cached.exists()

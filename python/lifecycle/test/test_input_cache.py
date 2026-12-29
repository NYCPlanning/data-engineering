import os
from pathlib import Path

import pytest

from dcpy.lifecycle import config, input_cache

MIB = 1024**2
NOW = 1_000_000.0
HOUR = 3600


def _version(
    cache: Path, key: str, version: str, mib: int, used: float, partial=None
) -> Path:
    """A cache entry of `mib` MiB, last used at `used`; with `partial`, a *.partial written then."""
    path = cache / key / version
    path.mkdir(parents=True)
    (path / f"{key}.parquet").write_bytes(b"x" * mib * MIB)
    if partial is not None:
        p = path / f"{key}.zip.unzipped.partial"
        p.mkdir()
        (p / "a").write_bytes(b"x")
        os.utime(p, (partial, partial))
    os.utime(path, (used, used))
    return path


def _left(cache: Path) -> set[str]:
    return {f"{e.path.parent.name}/{e.path.name}" for e in input_cache.entries(cache)}


def test_prune_deletes_least_recently_used_until_under_cap(tmp_path):
    for i, key in enumerate(["a", "b", "c", "d"]):
        _version(tmp_path, key, "1", 1, used=NOW - 10 * HOUR + i * HOUR)

    deleted = input_cache.prune(tmp_path, int(2.5 * MIB), now=NOW)

    # oldest first, and no more than needed
    assert [p.parent.name for p in deleted] == ["a", "b"]
    assert _left(tmp_path) == {"c/1", "d/1"}


def test_prune_under_cap_deletes_nothing(tmp_path):
    _version(tmp_path, "a", "1", 1, used=NOW - 10 * HOUR)
    assert input_cache.prune(tmp_path, 2 * MIB, now=NOW) == []
    assert _left(tmp_path) == {"a/1"}


def test_prune_keeps_needed_versions(tmp_path):
    needed = _version(tmp_path, "a", "1", 2, used=NOW - 10 * HOUR)
    _version(tmp_path, "a", "2", 1, used=NOW - 9 * HOUR)
    _version(tmp_path, "b", "1", 1, used=NOW - 8 * HOUR)

    deleted = input_cache.prune(tmp_path, 2 * MIB, keep=[needed], now=NOW)

    assert needed.is_dir()
    assert _left(tmp_path) == {"a/1"}
    assert len(deleted) == 2


def test_prune_spares_recently_used_and_in_flight(tmp_path):
    """Another build may be reading a version it touched, or still downloading one."""
    _version(tmp_path, "recent", "1", 1, used=NOW - 60)
    _version(tmp_path, "in_flight", "1", 1, used=NOW - 10 * HOUR, partial=NOW - 30)
    _version(
        tmp_path, "stale_partial", "1", 1, used=NOW - 10 * HOUR, partial=NOW - 5 * HOUR
    )

    input_cache.prune(tmp_path, 0, in_use=HOUR, now=NOW)

    # an abandoned *.partial doesn't hold its version forever
    assert _left(tmp_path) == {"recent/1", "in_flight/1"}


def test_prune_deletes_unzipped_gdb_with_its_version(tmp_path):
    path = _version(tmp_path, "cscl", "1", 1, used=NOW - 10 * HOUR)
    gdb = path / "cscl.zip.unzipped" / "cscl.gdb"
    gdb.mkdir(parents=True)
    (gdb / "a0000001.gdbtable").write_bytes(b"x" * MIB)
    os.utime(path, (NOW - 10 * HOUR, NOW - 10 * HOUR))

    [entry] = input_cache.entries(tmp_path)
    assert entry.size == 2 * MIB

    input_cache.prune(tmp_path, MIB, now=NOW)
    assert not path.exists()
    assert list((tmp_path / "cscl").iterdir()) == []


def test_prune_tolerates_a_version_deleted_meanwhile(tmp_path, monkeypatch):
    """Two builds pruning at once: the other got there first."""
    a = _version(tmp_path, "a", "1", 1, used=NOW - 10 * HOUR)
    _version(tmp_path, "b", "1", 1, used=NOW - 9 * HOUR)
    found = input_cache.entries(tmp_path)
    monkeypatch.setattr(input_cache, "entries", lambda _: found)
    import shutil

    shutil.rmtree(a)

    deleted = input_cache.prune(tmp_path, 0, now=NOW)
    assert {p.parent.name for p in deleted} == {"a", "b"}
    assert not (tmp_path / "b" / "1").exists()


def test_entries_clear_leftovers_of_an_interrupted_delete(tmp_path):
    _version(tmp_path, "a", "1", 1, used=NOW)
    leftover = tmp_path / "a" / ".2.deleting-abcd1234"
    leftover.mkdir()
    (leftover / "f").write_bytes(b"x")

    assert _left(tmp_path) == {"a/1"}
    assert not leftover.exists()


def test_entry_is_the_version_folder(tmp_path):
    assert input_cache.entry(tmp_path, tmp_path / "a" / "1" / "draft") == (
        tmp_path / "a" / "1"
    )
    assert input_cache.entry(tmp_path, tmp_path / "a" / "1") == tmp_path / "a" / "1"


@pytest.fixture
def no_cache_env(monkeypatch):
    for var in (
        config.CACHE_DIR_ENV,
        input_cache.MAX_GIB_ENV,
        input_cache.IN_USE_SECONDS_ENV,
    ):
        monkeypatch.delenv(var, raising=False)
    return monkeypatch


def test_pruning_is_off_unless_configured(no_cache_env, tmp_path):
    assert input_cache.max_bytes() is None
    old = _version(tmp_path, "a", "1", 1, used=NOW - 10 * HOUR)
    assert input_cache.prepare(tmp_path, []) == []
    assert old.exists()

    no_cache_env.setenv(config.CACHE_DIR_ENV, str(tmp_path))
    assert input_cache.max_bytes() == 3 * 1024**3
    no_cache_env.setenv(input_cache.MAX_GIB_ENV, "0.5")
    assert input_cache.max_bytes() == 512 * MIB


def test_prepare_touches_needed_and_prunes_the_rest(no_cache_env, tmp_path):
    no_cache_env.setenv(input_cache.MAX_GIB_ENV, "0")
    no_cache_env.setenv(input_cache.IN_USE_SECONDS_ENV, "60")
    needed = _version(tmp_path, "a", "1", 1, used=NOW - 10 * HOUR)
    other = _version(tmp_path, "b", "1", 1, used=NOW - 10 * HOUR)

    assert input_cache.prepare(tmp_path, [needed]) == [other]
    assert needed.stat().st_mtime > NOW  # touched: it's the most recently used now


def test_input_cache_dir_defaults_to_the_load_stage(no_cache_env, tmp_path):
    assert config.input_cache_dir() == config.local_data_path_for_stage("builds.load")
    no_cache_env.setenv(config.CACHE_DIR_ENV, str(tmp_path))
    assert config.input_cache_dir() == tmp_path


def test_max_entry_bytes_is_a_quarter_of_the_cap_unless_set(monkeypatch):
    monkeypatch.delenv(input_cache.MAX_ENTRY_GIB_ENV, raising=False)
    monkeypatch.delenv(config.CACHE_DIR_ENV, raising=False)
    monkeypatch.delenv(input_cache.MAX_GIB_ENV, raising=False)
    assert input_cache.max_entry_bytes() is None
    monkeypatch.setenv(input_cache.MAX_GIB_ENV, "4")
    assert input_cache.max_entry_bytes() == 1024**3
    monkeypatch.setenv(input_cache.MAX_ENTRY_GIB_ENV, "0.5")
    assert input_cache.max_entry_bytes() == 1024**3 // 2


def test_settle_keeps_a_small_entry_and_deletes_a_big_one(tmp_path):
    small = tmp_path / "run" / "a" / "1"
    small.mkdir(parents=True)
    (small / "f").write_bytes(b"x" * MIB)
    big = tmp_path / "run" / "b" / "1"
    big.mkdir(parents=True)
    (big / "f").write_bytes(b"x" * 3 * MIB)
    cache = tmp_path / "cache"

    assert input_cache.settle(small, cache / "a" / "1", 2 * MIB)
    assert not input_cache.settle(big, cache / "b" / "1", 2 * MIB)

    assert (cache / "a" / "1" / "f").exists()
    assert not small.exists() and not big.exists()
    assert not (cache / "b").exists()

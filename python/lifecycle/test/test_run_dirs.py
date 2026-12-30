import os

import pytest

from dcpy.lifecycle import config, run_dirs


@pytest.fixture
def lifecycle_env(monkeypatch, tmp_path):
    """A process that started on `tmp_path/base`, restored afterwards."""
    base = tmp_path / "base"
    monkeypatch.setenv(config.DATA_DIR_ENV, str(base))
    monkeypatch.setitem(config.CONF, "local_data_path", str(base))
    monkeypatch.delenv(config.CACHE_DIR_ENV, raising=False)
    monkeypatch.delenv(run_dirs.RUNS_DIR_ENV, raising=False)
    return monkeypatch, base


def test_use_is_off_without_a_runs_dir(lifecycle_env):
    _, base = lifecycle_env
    assert run_dirs.use("abc") is None
    assert config.get_build_dir("p", "1") == base / "builds" / "build" / "p" / "1"
    assert config.input_cache_dir() == base / "builds" / "load"
    assert run_dirs.run_dirs() == {}


def test_use_points_the_process_at_the_runs_dir(lifecycle_env, tmp_path):
    monkeypatch, base = lifecycle_env
    runs = tmp_path / "runs"
    monkeypatch.setenv(run_dirs.RUNS_DIR_ENV, str(runs))

    path = run_dirs.use("run-1")

    assert path == runs / "run-1" and path.is_dir()
    # read by everything after, and by subprocesses
    assert os.environ[config.DATA_DIR_ENV] == str(path)
    assert config.get_build_dir("p", "1") == path / "builds" / "build" / "p" / "1"
    # the cache stays where it was, outside the run
    assert config.input_cache_dir() == base / "builds" / "load"
    assert os.environ[config.CACHE_DIR_ENV] == str(base / "builds" / "load")

    # the same process, a later run: the cache doesn't follow the first run's dir
    assert run_dirs.use("run-2") == runs / "run-2"
    assert config.input_cache_dir() == base / "builds" / "load"
    assert set(run_dirs.run_dirs()) == {"run-1", "run-2"}


def test_use_keeps_a_configured_cache_dir(lifecycle_env, tmp_path):
    monkeypatch, _ = lifecycle_env
    monkeypatch.setenv(run_dirs.RUNS_DIR_ENV, str(tmp_path / "runs"))
    monkeypatch.setenv(config.CACHE_DIR_ENV, str(tmp_path / "cache"))
    run_dirs.use("run-1")
    assert config.input_cache_dir() == tmp_path / "cache"


def test_remove(lifecycle_env, tmp_path):
    monkeypatch, _ = lifecycle_env
    runs = tmp_path / "runs"
    monkeypatch.setenv(run_dirs.RUNS_DIR_ENV, str(runs))
    path = run_dirs.use("run-1")
    (path / "builds").mkdir()
    (path / "builds" / "f").write_text("x")
    (runs / ".run-0.deleting-abcd1234").mkdir()  # an interrupted remove

    assert run_dirs.remove("run-1")
    assert not run_dirs.remove("run-1")
    assert list(runs.iterdir()) == []


@pytest.mark.parametrize("key", ["", "..", ".hidden", "a/b"])
def test_use_refuses_a_key_that_isnt_a_name(lifecycle_env, tmp_path, key):
    monkeypatch, _ = lifecycle_env
    monkeypatch.setenv(run_dirs.RUNS_DIR_ENV, str(tmp_path / "runs"))
    with pytest.raises(ValueError):
        run_dirs.use(key)


def test_disk_report_names_the_run_dir_size_and_free_space(lifecycle_env, tmp_path):
    monkeypatch, _ = lifecycle_env
    assert run_dirs.disk_report("run-1") is None
    monkeypatch.setenv(run_dirs.RUNS_DIR_ENV, str(tmp_path / "runs"))
    (run_dirs.use("run-1") / "f").write_bytes(b"x" * 1024**2)  # type: ignore[operator]
    report = run_dirs.disk_report("run-1")
    assert report is not None
    assert "run-1 is 0.00 GiB" in report and "GiB free" in report


def test_disk_report_before_any_run_dir_exists(lifecycle_env, tmp_path):
    monkeypatch, _ = lifecycle_env
    monkeypatch.setenv(run_dirs.RUNS_DIR_ENV, str(tmp_path / "data" / "runs"))
    report = run_dirs.disk_report("run-1")
    assert report is not None and "GiB free" in report

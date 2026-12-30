"""Each run's lifecycle data dir: ops point at it, and the sweep deletes it once the run is over,
however it ended, keeping it while the run or a re-execution of it is in progress."""

import os
import time

import pytest
import run_data
from dagster import (
    DagsterInstance,
    DagsterRun,
    DagsterRunStatus,
    OpExecutionContext,
    build_sensor_context,
    job,
    op,
)
from dagster._core.storage.tags import ROOT_RUN_ID_TAG
from dagster._core.utils import make_new_run_id

from dcpy.lifecycle import config, run_dirs


@pytest.fixture
def runs(monkeypatch, tmp_path):
    base = tmp_path / "base"
    monkeypatch.setenv(config.DATA_DIR_ENV, str(base))
    monkeypatch.setitem(config.CONF, "local_data_path", str(base))
    monkeypatch.delenv(config.CACHE_DIR_ENV, raising=False)
    monkeypatch.delenv(run_data.KEEP_FAILED_ENV_VAR, raising=False)
    monkeypatch.setenv(run_dirs.RUNS_DIR_ENV, str(tmp_path / "runs"))
    return tmp_path / "runs"


SEEN: dict = {}


@op
def first(context: OpExecutionContext) -> str:
    run_data.use_run_dir(context)
    path = config.get_build_dir("p", "1")
    path.mkdir(parents=True)
    (path / "f").write_text("x")
    SEEN["cache"] = config.input_cache_dir()
    return str(path)


@op
def second(context: OpExecutionContext, path: str) -> None:
    run_data.use_run_dir(context)
    SEEN["second"] = (path, (config.get_build_dir("p", "1") / "f").read_text())


@job
def two_ops():
    second(first())


def test_ops_share_the_run_dir_and_the_cache_stays_out(runs, tmp_path):
    with DagsterInstance.ephemeral() as instance:
        result = two_ops.execute_in_process(instance=instance)
        assert result.success
        run_dir = runs / result.run_id
        assert SEEN["second"] == (
            str(run_dir / "builds" / "build" / "p" / "1"),
            "x",
        )
        assert SEEN["cache"] == tmp_path / "base" / "builds" / "load"

        assert run_data.sweep(instance) == {result.run_id: "succeeded"}
        assert not run_dir.exists()


def _add_run(instance, status, tags=None) -> str:
    run = DagsterRun(
        job_name="two_ops", run_id=make_new_run_id(), status=status, tags=tags or {}
    )
    instance.add_run(run)
    return run.run_id


def _dir(runs, key, age: float = 0):
    path = runs / key
    path.mkdir(parents=True)
    t = time.time() - age
    os.utime(path, (t, t))
    return path


def test_sweep_keeps_runs_in_progress_and_deletes_the_rest(runs):
    with DagsterInstance.ephemeral() as instance:
        queued = _add_run(instance, DagsterRunStatus.NOT_STARTED)
        started = _add_run(instance, DagsterRunStatus.STARTED)
        failed = _add_run(instance, DagsterRunStatus.FAILURE)
        canceled = _add_run(instance, DagsterRunStatus.CANCELED)
        # a failed run being re-executed: its re-execution uses its dir
        reexecuted = _add_run(instance, DagsterRunStatus.FAILURE)
        _add_run(instance, DagsterRunStatus.STARTED, {ROOT_RUN_ID_TAG: reexecuted})
        for key in (queued, started, failed, canceled, reexecuted):
            _dir(runs, key)
        _dir(runs, "unknown-new")
        _dir(runs, "unknown-old", age=run_data.UNKNOWN_RUN_GRACE_SECONDS + 60)

        removed = run_data.sweep(instance)

    assert removed == {
        failed: "failure",
        canceled: "canceled",
        "unknown-old": "no run recorded",
    }
    assert set(run_dirs.run_dirs()) == {queued, started, reexecuted, "unknown-new"}


def test_sweep_keeps_failed_runs_while_asked(runs, monkeypatch):
    monkeypatch.setenv(run_data.KEEP_FAILED_ENV_VAR, "3600")
    with DagsterInstance.ephemeral() as instance:
        failed = _add_run(instance, DagsterRunStatus.FAILURE)
        _dir(runs, failed)
        assert run_data.sweep(instance) == {}
        assert run_data.sweep(instance, now=time.time() + 3601) == {failed: "failure"}


def test_sensor_is_off_without_a_runs_dir(runs, monkeypatch):
    monkeypatch.delenv(run_dirs.RUNS_DIR_ENV)
    with DagsterInstance.ephemeral() as instance:
        result = run_data.lifecycle_run_dirs(build_sensor_context(instance=instance))
    assert "isn't set" in result.skip_message


def test_sensor_sweeps(runs):
    with DagsterInstance.ephemeral() as instance:
        failed = _add_run(instance, DagsterRunStatus.FAILURE)
        _dir(runs, failed)
        result = run_data.lifecycle_run_dirs(build_sensor_context(instance=instance))
    assert result.skip_message == "Deleted 1 run dir(s); 0 left"
    assert not (runs / failed).exists()


def test_a_runs_first_op_deletes_other_runs_dirs_even_failed_ones(runs, monkeypatch):
    monkeypatch.setenv(run_data.KEEP_FAILED_ENV_VAR, "3600")
    with DagsterInstance.ephemeral() as instance:
        failed = _add_run(instance, DagsterRunStatus.FAILURE)
        started = _add_run(instance, DagsterRunStatus.STARTED)
        _dir(runs, failed)
        _dir(runs, started)
        assert run_data.sweep(instance) == {}

        result = two_ops.execute_in_process(instance=instance)

        assert result.success
        assert set(run_dirs.run_dirs()) == {started, result.run_id}


@job(hooks={run_data.log_disk_on_success, run_data.log_disk_on_failure})
def hooked():
    second(first())


def test_disk_hooks_run_without_errors(runs):
    with DagsterInstance.ephemeral() as instance:
        result = hooked.execute_in_process(instance=instance)
        assert result.success
        kinds = [e.event_type_value for e in result.all_events]
        assert "HOOK_ERRORED" not in kinds
        assert kinds.count("HOOK_COMPLETED") == 2

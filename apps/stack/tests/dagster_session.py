"""Runs inside the runner, for the tests (conftest.Stack.session): loads the code location once,
then serves requests, one JSON object per line on stdin, a JSON reply per line on stdout.

Each `dagster` CLI call loads the definitions again, several seconds on a CI runner (a plain
`python -c` that imports dcpy, a second or so). Here each
request runs in a child forked from this process, with the definitions already imported, so it
starts at once, and whatever it changes in memory (env, caches) goes away with it.

Requests ({"op": ..., **args}):
  execute_job     job, run_config, tags: `dagster job execute`, in process
  materialize     select, run_config, partition: `dagster asset materialize`, in process
  wipe            assets (user strings): `dagster asset wipe`
  sensor_status   sensor, status (RUNNING or STOPPED): `dagster sensor start|stop`
  schedule_tick   schedule: one tick evaluated, as the daemon would, launching nothing
  sensor_tick     sensor: the same, for a sensor (`dagster sensor preview`)
  script          source, args, input: `python -c`, for the tests' S3 and connector scripts
Replies: {"ok": true, ...} or {"ok": false, "error": "<traceback>"}.
"""

import io
import json
import os
import sys
import tempfile
import time
import traceback

# Replies only on stdout; anything printed or logged goes to stderr.
replies = os.fdopen(os.dup(1), "w")
os.dup2(2, 1)
sys.path.insert(0, os.getcwd())  # the code location, apps/dagster

import dagster as dg  # noqa: E402
from dagster._core.scheduler.instigation import (  # noqa: E402
    InstigatorStatus,
    InstigatorType,
)
from definitions import defs  # noqa: E402


def execute_job(instance, job, run_config=None, tags=None):
    result = defs.resolve_job_def(job).execute_in_process(
        run_config=run_config, instance=instance, tags=tags, raise_on_error=False
    )
    return {"success": result.success, "run_id": result.run_id}


def materialize(instance, select, run_config=None, partition=None):
    key = dg.AssetKey.from_user_string(select)
    job = defs.resolve_implicit_job_def_def_for_assets([key])
    result = job.execute_in_process(
        run_config=run_config,
        instance=instance,
        asset_selection=[key],
        partition_key=partition,
        raise_on_error=False,
    )
    return {"success": result.success, "run_id": result.run_id}


def wipe(instance, assets):
    instance.wipe_assets([dg.AssetKey.from_user_string(a) for a in assets])
    return {}


def sensor_status(instance, sensor, status, wait_seconds=60):
    # A sensor has state once the daemon has seen it, which on a stack that just came up can
    # take a few of its loops: wait for it rather than fail.
    deadline = time.monotonic() + wait_seconds
    while True:
        states = [
            s
            for s in instance.all_instigator_state(
                instigator_type=InstigatorType.SENSOR
            )
            if s.name == sensor
        ]
        if states or time.monotonic() > deadline:
            break
        time.sleep(1)
    if not states:
        raise ValueError(
            f"No state for sensor {sensor} after {wait_seconds} s: is the daemon running?"
        )
    for state in states:
        instance.update_instigator_state(state.with_status(InstigatorStatus[status]))
    return {}


def _request(r: dg.RunRequest, job_assets) -> dict:
    return {
        "run_config": r.run_config,
        "tags": dict(r.tags),
        "partition": r.partition_key,
        # What a request materializes: its own selection, else every asset its job targets.
        "assets": sorted(k.to_user_string() for k in (r.asset_selection or job_assets)),
    }


def schedule_tick(instance, schedule):
    sched = defs.resolve_schedule_def(schedule)
    result = sched.evaluate_tick(dg.build_schedule_context(instance=instance))
    job_assets = defs.resolve_job_def(sched.job_name).asset_layer.executable_asset_keys
    return {
        "default_status": sched.default_status.value,
        "requests": [_request(r, job_assets) for r in result.run_requests or []],
    }


def sensor_tick(instance, sensor):
    sens = defs.resolve_sensor_def(sensor)
    # The daemon resolves requests for dynamic partitions against the instance; so must this.
    with dg.partition_loading_context(dynamic_partitions_store=instance):
        result = sens.evaluate_tick(
            dg.build_sensor_context(instance=instance, definitions=defs)
        )
    return {
        "requests": len(result.run_requests or []),
        "partitions": sorted(
            f"{r.asset_selection[0].to_user_string() if r.asset_selection else ''}:"
            f"{r.partition_key or ''}"
            for r in result.run_requests or []
        ),
        "skip": result.skip_message,
    }


def script(instance, source, args=(), input=""):
    """A Python script, as `python -c source *args` with `input` on stdin would run it;
    returns its stdout. Here it skips Python's start and dcpy's imports."""
    out = io.BytesIO()
    sys.argv = ["-c", *args]
    sys.stdin = io.TextIOWrapper(io.BytesIO(input.encode()), encoding="utf-8")
    sys.stdout = io.TextIOWrapper(out, encoding="utf-8")
    exec(compile(source, "<script>", "exec"), {"__name__": "__main__"})
    sys.stdout.flush()
    return {"stdout": out.getvalue().decode()}


OPS = {
    f.__name__: f
    for f in (
        execute_job,
        materialize,
        wipe,
        sensor_status,
        schedule_tick,
        sensor_tick,
        script,
    )
}


def serve(request: dict) -> dict:
    """Run one request in a forked child; its reply comes back through a file."""
    fd, path = tempfile.mkstemp(suffix=".json")
    os.close(fd)
    pid = os.fork()
    if pid == 0:
        try:
            op = OPS[request.pop("op")]
            with dg.DagsterInstance.get() as instance:
                reply = {"ok": True, **op(instance, **request)}
        except BaseException:
            reply = {"ok": False, "error": traceback.format_exc()}
        with open(path, "w") as f:
            json.dump(reply, f)
        sys.stdout.flush()
        sys.stderr.flush()
        os._exit(0)
    _, status = os.waitpid(pid, 0)
    try:
        with open(path) as f:
            return json.load(f)
    except (OSError, ValueError):
        return {"ok": False, "error": f"the request's process exited ({status})"}
    finally:
        os.unlink(path)


replies.write(json.dumps({"ok": True, "ready": True}) + "\n")
replies.flush()
for line in sys.stdin:
    if line.strip():
        replies.write(json.dumps(serve(json.loads(line))) + "\n")
        replies.flush()

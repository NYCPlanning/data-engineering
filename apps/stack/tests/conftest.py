"""Harness for integration tests against the running stack (apps/stack/docker-compose.yml).

Tests drive the stack the way a person would: the `dcpy` CLI inside the runner container, and
Dagster through dagster_session.py there, which does what the `dagster` CLI would (execute a
job, materialize, wipe, start or stop a sensor) without loading the definitions on every call;
runs execute in process. Checks read files (buckets through the S3 gateway, the SFTP server's disk) or tables
(Postgres), never dcpy's Python API. Standard library and pytest only, so this runs from any
Python on the host. Bring the stack up first, or use apps/stack/test.sh.

Each test clears the destinations it writes to before it starts, with `clear_blob` and
`clear_sftp`; tests don't share data.
"""

import json
import os
import subprocess
import tempfile
import time
from collections import defaultdict
from collections.abc import Iterator
from dataclasses import dataclass, field
from pathlib import Path
from typing import IO

import pytest

STACK_DIR = Path(__file__).resolve().parent.parent
RUNNER = "de-dagster-runner"
REPO = "/app/data-engineering"
DAGSTER_DIR = f"{REPO}/apps/dagster"
SFTP_HOME = "/home/dedev"
# Run config for runs the tests execute with the CLI: one process, not one per op. Runs the daemon
# launches (sensors, de-tools) keep the default, multiprocess executor.
IN_PROCESS = {"execution": {"config": {"in_process": {}}}}

# Run in the runner, which has boto3 and the gateway's credentials in its env. Reads only.
_LIST_BLOB = """
import json, sys
from dcpy.utils import s3
bucket, prefix = sys.argv[1], sys.argv[2]
keys = []
for page in s3.client().get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix):
    keys += [o["Key"] for o in page.get("Contents", [])]
print(json.dumps(sorted(keys)))
"""
_LIST_BLOB_TIMES = """
import json, sys
from dcpy.utils import s3
bucket, prefix = sys.argv[1], sys.argv[2]
found = {}
for page in s3.client().get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix):
    found.update({o["Key"]: o["LastModified"].isoformat() for o in page.get("Contents", [])})
print(json.dumps(found))
"""
_READ_BLOB = """
import sys
from dcpy.utils import s3
body = s3.client().get_object(Bucket=sys.argv[1], Key=sys.argv[2])["Body"].read()
sys.stdout.buffer.write(body)
"""
_PUT_BLOB = """
import sys
from dcpy.utils import s3
s3.client().put_object(Bucket=sys.argv[1], Key=sys.argv[2], Body=sys.stdin.buffer.read())
"""
_CLEAR_BLOB = """
import sys
from dcpy.utils import s3
bucket, prefix = sys.argv[1], sys.argv[2]
client = s3.client()
for page in client.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix):
    for o in page.get("Contents", []):
        client.delete_object(Bucket=bucket, Key=o["Key"])
"""
# Push a file through a registered connector, the way distribute will. The act, not a check.
_PUSH = """
import sys, tempfile
from pathlib import Path
import dcpy.gde
from dcpy.lifecycle.connector_registry import connectors
dcpy.gde.setup()
name, key, content = sys.argv[1:4]
path = Path(tempfile.mkdtemp()) / Path(key).name
path.write_text(content)
connectors[name].push(key, filepath=path)
"""


@dataclass
class Stack:
    compose: list[str]
    _session: subprocess.Popen | None = field(default=None, repr=False)
    _session_log: IO | None = field(default=None, repr=False)

    def run(
        self, *args: str, check: bool = True, input: str | None = None
    ) -> subprocess.CompletedProcess:
        start = time.monotonic()
        result = subprocess.run(
            [*self.compose, *args], capture_output=True, text=True, input=input
        )
        _record(args, time.monotonic() - start)
        if check and result.returncode != 0:
            raise AssertionError(
                f"{' '.join(args)} exited {result.returncode}\n"
                f"stdout:\n{result.stdout}\nstderr:\n{result.stderr}"
            )
        return result

    def exec(self, service: str, *cmd: str, workdir: str | None = None, **kwargs):
        opts = ["-w", workdir] if workdir else []
        return self.run("exec", "-T", *opts, service, *cmd, **kwargs)

    # The runner's CLIs
    def dagster(self, *args: str, **kwargs) -> subprocess.CompletedProcess:
        return self.exec(RUNNER, "dagster", *args, workdir=DAGSTER_DIR, **kwargs)

    def session(self, op: str, **args) -> dict:
        """A request to dagster_session.py in the runner, started on first use: the
        definitions load once per test session, not once per `dagster` call."""
        if self._session is None or self._session.poll() is not None:
            self._session_log = tempfile.TemporaryFile("w+")
            self._session = subprocess.Popen(
                [*self.compose, "exec", "-T", "-w", DAGSTER_DIR, RUNNER,
                 "python", f"{REPO}/apps/stack/tests/dagster_session.py"],
                stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=self._session_log,
                text=True,
            )  # fmt: skip
            self._session_reply()
        start = time.monotonic()
        self._session.stdin.write(json.dumps({"op": op, **args}) + "\n")
        self._session.stdin.flush()
        reply = self._session_reply()
        what = args.get("source", "").strip().splitlines()[:1] + args.get("args", [])
        _record(
            (
                "session",
                op,
                " ".join(what) if op == "script" else json.dumps(args)[:80],
            ),
            time.monotonic() - start,
        )
        return reply

    def _session_reply(self) -> dict:
        line = self._session.stdout.readline()
        reply = json.loads(line) if line else {"ok": False, "error": "session exited"}
        if not reply["ok"]:
            self._session_log.seek(0)
            log = self._session_log.read()[-5000:]
            raise AssertionError(f"{reply['error']}\nsession log (tail):\n{log}")
        return reply

    def close(self) -> None:
        if self._session is not None:
            self._session.stdin.close()
            self._session.wait(timeout=30)

    def execute_job(
        self,
        job: str,
        config: dict | None = None,
        tags: dict | None = None,
        env: dict | None = None,
    ) -> str:
        """`dagster job execute`, in process. Returns the run id. With env, through the CLI
        itself: dcpy reads some settings (PRODUCT_METADATA_REPO_PATH) once, at import."""
        if env:
            path = f"/tmp/stack-test-{job}.json"
            self.exec(
                RUNNER, "sh", "-c", f"cat > {path}",
                input=json.dumps({**(config or {}), **IN_PROCESS}),
            )  # fmt: skip
            env_args = [a for k, v in env.items() for a in ("-e", f"{k}={v}")]
            tag_args = ["--tags", json.dumps(tags)] if tags else []
            self.run(
                "exec", "-T", "-w", DAGSTER_DIR, *env_args, RUNNER,
                "dagster", "job", "execute", "-m", "definitions", "-a", "defs", "-j", job,
                "--config", path, *tag_args,
            )  # fmt: skip
            return ""
        reply = self.session("execute_job", job=job, run_config=config, tags=tags)
        assert reply["success"], f"{job} run {reply['run_id']} failed"
        return reply["run_id"]

    def materialize(
        self, asset: str, config: dict | None = None, partition: str | None = None
    ) -> str:
        """`dagster asset materialize`, in process. Returns the run id."""
        reply = self.session(
            "materialize", select=asset, run_config=config, partition=partition
        )
        assert reply["success"], f"{asset} run {reply['run_id']} failed"
        return reply["run_id"]

    def wipe(self, *assets: str) -> None:
        """`dagster asset wipe`."""
        self.session("wipe", assets=list(assets))

    def sensor_status(self, sensor: str, status: str) -> None:
        """`dagster sensor start` (RUNNING) or `stop` (STOPPED)."""
        self.session("sensor_status", sensor=sensor, status=status)

    def sensor_tick(self, sensor: str) -> dict:
        """One tick of a sensor, evaluated (`dagster sensor preview`): {"requests": how many
        runs it asks for, "partitions": each as `<asset>:<partition>`, "skip": its skip
        reason}. Launches nothing."""
        return self.session("sensor_tick", sensor=sensor)

    def dcpy(self, *args: str, **kwargs) -> subprocess.CompletedProcess:
        # DCP's CLI by module, not the `dcpy` console script: an image's console scripts are
        # fixed when it's built, and these tests run the mounted repo on an older image too.
        return self.exec(RUNNER, "python", "-m", "dcpy.gde", *args, **kwargs)

    def python(self, source: str, *args: str, input: str = "") -> str:
        """`python -c source *args` in the runner, through the session (no interpreter start
        or imports per call). Returns its stdout."""
        return self.session("script", source=source, args=list(args), input=input)[
            "stdout"
        ]

    def schedule_tick(self, schedule: str) -> dict:
        """One tick of a schedule, evaluated as the daemon would: {"default_status",
        "requests"}, each request's run_config, tags and the assets it would materialize.
        Launches nothing."""
        return self.session("schedule_tick", schedule=schedule)

    def push(self, connector: str, key: str, content: str) -> None:
        self.python(_PUSH, connector, key, content)

    # Tables
    def sql(self, database: str, query: str) -> list[list[str]]:
        out = self.exec(
            "postgres", "psql", "-U", "dagster", "-d", database, "-AtX", "-F", "\t",
            "-v", "ON_ERROR_STOP=1", "-c", query,
        ).stdout  # fmt: skip
        return [line.split("\t") for line in out.splitlines() if line]

    # The daemon's sensor ticks
    def _ticks(self, sensor: str, after: int) -> list[tuple[int, str]]:
        rows = self.sql(
            "dagster",
            "select id, status from job_ticks where type = 'SENSOR' and id > "
            f"{after} and tick_body::json->>'job_name' = '{sensor}' order by id",
        )
        return [(int(i), s) for i, s in rows]

    def last_tick(self) -> int:
        return int(
            self.sql("dagster", "select coalesce(max(id), 0) from job_ticks")[0][0]
        )

    def wait_for_ticks(
        self, sensor: str, n: int = 1, after: int | None = None, timeout: float = 120
    ) -> None:
        """Wait until n ticks of a sensor that started after tick id `after` (default: now)
        have finished. A sensor's ticks run one at a time, so any tick before them is done too."""
        after = self.last_tick() if after is None else after
        deadline = time.time() + timeout
        while time.time() < deadline:
            if sum(s != "STARTED" for _, s in self._ticks(sensor, after)) >= n:
                return
            time.sleep(1)
        raise AssertionError(f"{n} tick(s) of {sensor} didn't finish in {timeout}s")

    def wait_for_tick_in_flight(self, sensor: str, timeout: float = 120) -> None:
        """Wait until the sensor's latest tick, if one is under way, has finished."""
        deadline = time.time() + timeout
        while time.time() < deadline:
            latest = self.sql(
                "dagster",
                "select status from job_ticks where type = 'SENSOR' and "
                f"tick_body::json->>'job_name' = '{sensor}' order by id desc limit 1",
            )
            if latest != [["STARTED"]]:
                return
            time.sleep(1)
        raise AssertionError(f"{sensor}'s tick didn't finish in {timeout}s")

    # Files in a bucket, through the gateway
    def list_blob(self, bucket: str, prefix: str = "") -> list[str]:
        out = self.python(_LIST_BLOB, bucket, prefix)
        return json.loads(out)

    def list_blob_times(self, bucket: str, prefix: str = "") -> dict[str, str]:
        """{key: last modified} under a prefix."""
        out = self.python(_LIST_BLOB_TIMES, bucket, prefix)
        return json.loads(out)

    def read_blob(self, bucket: str, key: str) -> str:
        return self.python(_READ_BLOB, bucket, key)

    def put_blob(self, bucket: str, key: str, content: str) -> None:
        """Write a file straight to a bucket, for state no job writes (e.g. a published
        version a test starts from)."""
        self.python(_PUT_BLOB, bucket, key, input=content)

    def clear_blob(self, bucket: str, prefix: str) -> None:
        assert prefix, "clear a prefix, not a whole bucket"
        self.python(_CLEAR_BLOB, bucket, prefix)

    # Files on the SFTP server, read from its disk
    def list_sftp(self, path: str = "upload") -> list[str]:
        out = self.exec(
            "sftp-server", "find", f"{SFTP_HOME}/{path}", "-mindepth", "1", "-type", "f"
        ).stdout
        return sorted(
            line.removeprefix(f"{SFTP_HOME}/") for line in out.splitlines() if line
        )

    def clear_sftp(self, path: str = "upload") -> None:
        self.exec(
            "sftp-server", "find", f"{SFTP_HOME}/{path}", "-mindepth", "1", "-delete"
        )


# Seconds spent in each docker compose call, by test, for the summary at the end of the run.
_calls: dict[str, list[tuple[float, str]]] = defaultdict(list)
_current = {"test": "(setup)"}


def _describe(args: tuple[str, ...]) -> str:
    words = [a for a in args if a not in ("exec", "-T")]
    if "-c" in words:  # an inline script: its first line says what it is
        i = words.index("-c")
        words[i + 1] = words[i + 1].strip().splitlines()[0][:40]
    return " ".join(words)[:110]


def _record(args: tuple[str, ...], seconds: float) -> None:
    _calls[_current["test"]].append((seconds, _describe(args)))


@pytest.hookimpl(wrapper=True)
def pytest_runtest_protocol(item, nextitem):
    _current["test"] = item.nodeid.split("::")[-1]
    try:
        return (yield)
    finally:
        _current["test"] = "(between tests)"


def pytest_terminal_summary(terminalreporter):
    tr = terminalreporter
    tr.section("stack calls (seconds)")
    for test, calls in _calls.items():
        tr.write_line(f"{sum(s for s, _ in calls):7.1f}  {test} ({len(calls)} calls)")
        for seconds, what in calls:
            if seconds >= 1:
                tr.write_line(f"    {seconds:6.1f}  {what}")


# CI splits the files across runners, each with its own stack: STACK_SHARD=<k>/<n> runs shard k
# of n. Files are dealt out longest first, by their seconds in CI; a file not listed counts as
# DEFAULT_SECONDS. Update these when a file's time changes a lot, so the shards stay even.
FILE_SECONDS: dict[str, float] = {
    "test_builds.py": 100,
    "test_build_from_build.py": 100,
    "test_ingest_dependencies.py": 75,
    "test_ingest.py": 70,
    "test_de_tools.py": 50,
    "test_grid.py": 30,
    "test_handed_over.py": 30,
    "test_stack.py": 25,
    "test_app_db_schemas.py": 20,
    "test_migration.py": 20,
    "test_ingest_schedule.py": 12,
    "test_catalog.py": 10,
    "test_live_versions.py": 15,
    "test_postgres_schemas.py": 10,
    "test_real_inputs.py": 15,
    "test_de_tools_postgres_notebook.py": 10,
}
DEFAULT_SECONDS = 30


def shards(files: list[str], n: int) -> list[list[str]]:
    """Files dealt into n shards, each to the one with the least time so far."""
    dealt: list[list[str]] = [[] for _ in range(n)]
    loads = [0.0] * n
    for f in sorted(files, key=lambda f: (-FILE_SECONDS.get(f, DEFAULT_SECONDS), f)):
        i = loads.index(min(loads))
        dealt[i].append(f)
        loads[i] += FILE_SECONDS.get(f, DEFAULT_SECONDS)
    return dealt


def pytest_collection_modifyitems(config, items):
    shard = os.environ.get("STACK_SHARD")
    if not shard:
        return
    k, n = (int(x) for x in shard.split("/"))
    mine = set(shards(sorted({i.path.name for i in items}), n)[k - 1])
    config.hook.pytest_deselected(items=[i for i in items if i.path.name not in mine])
    items[:] = [i for i in items if i.path.name in mine]


@pytest.fixture(scope="session")
def stack() -> Iterator[Stack]:
    compose = ["docker", "compose", "-f", str(STACK_DIR / "docker-compose.yml")]
    for overlay in filter(
        None, os.environ.get("STACK_COMPOSE_OVERLAYS", "").split(":")
    ):
        compose += ["-f", str(STACK_DIR / overlay)]
    s = Stack(compose)
    running = s.run("ps", "--status", "running", "--services").stdout.split()
    if RUNNER not in running:
        pytest.exit(
            "The stack isn't running: apps/stack/test.sh brings it up and runs the tests",
            returncode=2,
        )
    yield s
    s.close()

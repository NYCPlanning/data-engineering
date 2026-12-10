"""Harness for integration tests against the running stack (apps/stack/docker-compose.yml).

Tests drive the stack the way a person would: the `dagster` and `dcpy` CLIs inside the runner
container. Checks read files (buckets through the S3 gateway, the SFTP server's disk) or tables
(Postgres), never dcpy's Python API. Standard library and pytest only, so this runs from any
Python on the host. Bring the stack up first, or use apps/stack/test.sh.

Each test clears the destinations it writes to before it starts, with `clear_blob` and
`clear_sftp`; tests don't share data.
"""

import json
import os
import subprocess
import time
from collections import defaultdict
from dataclasses import dataclass
from pathlib import Path

import pytest

STACK_DIR = Path(__file__).resolve().parent.parent
RUNNER = "de-dagster-runner"
DAGSTER_DIR = "/app/data-engineering/apps/dagster"
SFTP_HOME = "/home/dedev"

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
# Evaluate one tick of a schedule, as the daemon would, without launching anything: its run
# requests (run config, tags, the assets they'd materialize) and default status, as JSON on the last line. Run in DAGSTER_DIR.
_SCHEDULE_TICK = """
import json, sys
from dagster import DagsterInstance, build_schedule_context
from definitions import defs
schedule = defs.get_schedule_def(sys.argv[1])
with DagsterInstance.get() as instance:
    result = schedule.evaluate_tick(build_schedule_context(instance=instance))
# What a request materializes: its own selection, else every asset its schedule's job targets.
job_assets = defs.resolve_job_def(schedule.job_name).asset_layer.executable_asset_keys
requests = [
    {
        "run_config": r.run_config,
        "tags": dict(r.tags),
        "assets": sorted(
            k.to_user_string() for k in (r.asset_selection or job_assets)
        ),
    }
    for r in result.run_requests or []
]
print()
print(json.dumps({"default_status": schedule.default_status.value, "requests": requests}))
"""


@dataclass
class Stack:
    compose: list[str]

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

    def dcpy(self, *args: str, **kwargs) -> subprocess.CompletedProcess:
        # DCP's CLI by module, not the `dcpy` console script: an image's console scripts are
        # fixed when it's built, and these tests run the mounted repo on an older image too.
        return self.exec(RUNNER, "python", "-m", "dcpy.gde", *args, **kwargs)

    def schedule_tick(self, schedule: str) -> dict:
        """One tick of a schedule, evaluated: {"default_status", "requests"}, each request's
        run_config, tags and the assets it would materialize. Launches nothing."""
        out = self.exec(
            RUNNER, "python", "-c", _SCHEDULE_TICK, schedule, workdir=DAGSTER_DIR
        ).stdout
        return json.loads(out.strip().splitlines()[-1])

    def push(self, connector: str, key: str, content: str) -> None:
        self.exec(RUNNER, "python", "-c", _PUSH, connector, key, content)

    # Tables
    def sql(self, database: str, query: str) -> list[list[str]]:
        out = self.exec(
            "postgres", "psql", "-U", "dagster", "-d", database, "-AtX", "-F", "\t",
            "-v", "ON_ERROR_STOP=1", "-c", query,
        ).stdout  # fmt: skip
        return [line.split("\t") for line in out.splitlines() if line]

    # Files in a bucket, through the gateway
    def list_blob(self, bucket: str, prefix: str = "") -> list[str]:
        out = self.exec(RUNNER, "python", "-c", _LIST_BLOB, bucket, prefix).stdout
        return json.loads(out)

    def list_blob_times(self, bucket: str, prefix: str = "") -> dict[str, str]:
        """{key: last modified} under a prefix."""
        out = self.exec(RUNNER, "python", "-c", _LIST_BLOB_TIMES, bucket, prefix).stdout
        return json.loads(out)

    def read_blob(self, bucket: str, key: str) -> str:
        return self.exec(RUNNER, "python", "-c", _READ_BLOB, bucket, key).stdout

    def put_blob(self, bucket: str, key: str, content: str) -> None:
        """Write a file straight to a bucket, for state no job writes (e.g. a published
        version a test starts from)."""
        self.exec(RUNNER, "python", "-c", _PUT_BLOB, bucket, key, input=content)

    def clear_blob(self, bucket: str, prefix: str) -> None:
        assert prefix, "clear a prefix, not a whole bucket"
        self.exec(RUNNER, "python", "-c", _CLEAR_BLOB, bucket, prefix)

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


@pytest.fixture(scope="session")
def stack() -> Stack:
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
    return s

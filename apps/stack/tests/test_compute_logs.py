"""Run logs reach the UI, per apps/dagster/dagster.yaml: a run on the runner prints to stdout and
logs through a dcpy logger. Its captured stdout is in the builds bucket and readable from the
webserver (de-dagster, another container) over GraphQL, and the dcpy line is in the run's event
log. A throwaway op, no seeded data."""

import json
import time

from conftest import Stack

STDOUT_LINE = "compute-logs-stdout-line"
DCPY_LINE = "compute-logs-dcpy-line"
# Seconds for the webserver to see the uploaded logs.
READ_TIMEOUT = 60

_RUN = f"""
import dagster as dg
from dcpy.utils.logging import logger

@dg.op
def log_lines():
    print("{STDOUT_LINE}")
    logger.info("{DCPY_LINE}")

@dg.job
def log_job():
    log_lines()

with dg.DagsterInstance.get() as instance:
    result = log_job.execute_in_process(instance=instance, raise_on_error=False)
print(result.run_id if result.success else "")
"""

_GRAPHQL = """
import json, sys, urllib.request

def post(query, variables):
    request = urllib.request.Request(
        "http://de-dagster:3000/graphql",
        data=json.dumps({"query": query, "variables": variables}).encode(),
        headers={"Content-Type": "application/json"},
    )
    return json.load(urllib.request.urlopen(request, timeout=60))["data"]

run_id = sys.argv[1]
captured = post(
    "query($key: [String!]!) { capturedLogs(logKey: $key) { stdout stderr } }",
    {"key": [run_id, "compute_logs", "log_lines"]},
)["capturedLogs"]
events = post(
    "query($id: ID!) { logsForRun(runId: $id) { ... on EventConnection "
    "{ events { ... on MessageEvent { message } } } } }",
    {"id": run_id},
)["logsForRun"]["events"]
print(json.dumps({
    "stdout": captured["stdout"] or "",
    "stderr": captured["stderr"] or "",
    "messages": [e["message"] for e in events if "message" in e],
}))
"""


def test_stdout_and_dcpy_logger_are_visible_from_the_webserver(stack: Stack):
    run_id = stack.python(_RUN).strip().splitlines()[-1]
    assert run_id, "the throwaway run failed"

    uploaded = stack.list_blob("builds", f"dagster-compute-logs/storage/{run_id}/")
    assert uploaded, "no captured logs in the builds bucket"

    deadline = time.time() + READ_TIMEOUT
    while True:
        logs = json.loads(stack.python(_GRAPHQL, run_id))
        if STDOUT_LINE in logs["stdout"] or time.time() > deadline:
            break
        time.sleep(2)

    assert STDOUT_LINE in logs["stdout"], logs
    assert any(DCPY_LINE in m for m in logs["messages"]), logs["messages"]

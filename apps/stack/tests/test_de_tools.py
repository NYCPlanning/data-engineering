"""de-tools' launch page against the stack's Dagster, per apps/dagster/SPEC.md (Launching runs):
a launch from the page starts exactly one run, and an identical launch while it's queued or
running returns that run.

The page is driven headless (Streamlit's AppTest) inside the de-tools container, the same code
and env as the app at http://127.0.0.1:8501, so a browser isn't needed."""

import json

import pytest
from conftest import Stack

TOOLS = "de-tools"
QA_DIR = "/app/data-engineering/apps/qa"
PRODUCT = "template"

# Runs in de-tools: two people open the page and ask for the same build; then a third launcher
# (the CLI, an API caller) asks too, through dcpy's helper. Prints what each saw.
_DRIVE = """
import json, sys
sys.path.insert(0, "src")
from streamlit.testing.v1 import AppTest
from dcpy.lifecycle.launch import dagster

PAGE = "import dcpy.gde\\ndcpy.gde.setup()\\nfrom pages.launch.launch import launch\\nlaunch()"
REQUEST = {"product": "%(product)s"}

def open_page():
    at = AppTest.from_string(PAGE, default_timeout=180).run()
    at.radio(key="launch_job").set_value("build").run()
    at.selectbox(key="launch_build_product").set_value("%(product)s").run()
    assert not at.exception, at.exception
    return at

def button(at):
    return next(b for b in at.button if b.label == "Launch")

first = open_page()
enabled_before = not button(first).disabled
button(first).click().run()
assert not first.exception, first.exception
launched = first.session_state["launch_last"]

second = open_page()
again = dagster.DagsterClient().launch("build", REQUEST)
print(json.dumps({
    "enabled_before": enabled_before,
    "launched": launched.run_id,
    "first_disabled_after": button(first).disabled,
    "second_disabled": button(second).disabled,
    "second_info": [i.value for i in second.info],
    "again": again.run_id,
    "again_existing": again.existing,
    "hash": dagster.request_hash("build", REQUEST),
}))
""" % {"product": PRODUCT}

_TERMINATE = """
import sys
from dcpy.lifecycle.launch import dagster
c = dagster.DagsterClient()
c._gql("mutation($id: String!) { terminateRun(runId: $id) { __typename } }", {"id": sys.argv[1]})
"""


def _clear_in_flight(stack: Stack) -> None:
    # A template run still in flight from an interrupted test would be the "matching run".
    stack.sql(
        "dagster",
        "delete from runs where status in ('QUEUED', 'NOT_STARTED', 'STARTING', 'STARTED') "
        "and run_id in (select run_id from run_tags where key = 'product' "
        f"and value = '{PRODUCT}')",
    )


@pytest.fixture
def tools(stack: Stack) -> Stack:
    running = stack.run("ps", "--status", "running", "--services").stdout.split()
    if TOOLS not in running:
        pytest.fail(f"{TOOLS} isn't running")
    _clear_in_flight(stack)
    return stack


def test_launch_page_starts_one_run(tools: Stack):
    out = tools.exec(TOOLS, "python", "-c", _DRIVE, workdir=QA_DIR).stdout
    seen = json.loads(out.strip().splitlines()[-1])
    run_id = seen["launched"]
    try:
        assert seen["enabled_before"]
        # Whoever opens the page next sees the run, not a button.
        assert seen["first_disabled_after"]
        assert seen["second_disabled"]
        assert any(run_id in info for info in seen["second_info"])
        # Any other launcher gets the same run back.
        assert seen["again"] == run_id and seen["again_existing"]

        rows = tools.sql(
            "dagster",
            "select r.run_id, r.pipeline_name from runs r join run_tags t "
            "on t.run_id = r.run_id where t.key = 'request_hash' "
            f"and t.value = '{seen['hash']}' and r.status not in "
            "('SUCCESS', 'FAILURE', 'CANCELED')",
        )
        assert rows == [[run_id, "build"]]
        tags = dict(
            tools.sql(
                "dagster",
                f"select key, value from run_tags where run_id = '{run_id}'",
            )
        )
        assert tags["product"] == PRODUCT
    finally:
        tools.exec(TOOLS, "python", "-c", _TERMINATE, run_id, check=False)

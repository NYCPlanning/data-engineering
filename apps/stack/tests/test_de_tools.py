"""de-tools' lifecycle pages (/lifecycle-build, /lifecycle-promote) against the stack's Dagster,
per apps/dagster/SPEC.md (Launching runs): a launch from the page starts exactly one run, and an
identical launch while it's queued or running returns that run. Promote lists a product's builds and promotes the one
picked, to a draft in the stack's publishing store.

The page is driven headless (Streamlit's AppTest) inside the de-tools container, the same code
and env as the app at http://127.0.0.1:8501, so a browser isn't needed."""

import json

import pytest
from conftest import RUNNER, Stack

TOOLS = "de-tools"
QA_DIR = "/app/data-engineering/apps/qa"
PRODUCT = "template"
PUBLISHING = "edm-publishing"

# Runs in de-tools: two people open the page and ask for the same build; then a third launcher
# (the CLI, an API caller) asks too, through dcpy's helper. Prints what each saw.
_DRIVE = """
import json, sys
sys.path.insert(0, "src")
from streamlit.testing.v1 import AppTest
from dcpy.lifecycle.launch import dagster

PAGE = "import dcpy.gde\\ndcpy.gde.setup()\\nfrom pages.launch.launch import job_page\\njob_page('build')"
REQUEST = {"product": "%(product)s"}

def open_page():
    at = AppTest.from_string(PAGE, default_timeout=180).run()
    at.selectbox(key="launch_build_product").set_value("%(product)s").run()
    assert not at.exception, at.exception
    return at

def button(at):
    return at.button(key="launch_build_go")

first = open_page()
enabled_before = not button(first).disabled
button(first).click().run()
assert not first.exception, first.exception
launched = first.session_state["launch_build_last"]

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

# A build to promote, as a build uploads it: builds/<product>/<build id>/build/.
BUILD_VERSION = "2099"
BUILD_ID = f"20991231T2359-{BUILD_VERSION}"
SUMMARY = "detools"
_SEED_BUILD = """
import json, sys
from dcpy.utils import s3
bucket, prefix, version = sys.argv[1:4]
metadata = {
    "timestamp": "2099-12-31T23:59:00",
    "version": version,
    "recipe": {"name": "Template", "product": "template", "inputs": {}},
}
client = s3.client()
client.put_object(Bucket=bucket, Key=prefix + "build_metadata.json", Body=json.dumps(metadata))
client.put_object(Bucket=bucket, Key=prefix + "templatedb.csv", Body="id\\n1\\n")
"""

# Runs in de-tools: pick the product on the promote page, then the build, describe it, submit.
_PROMOTE = """
import json, sys
sys.path.insert(0, "src")
from streamlit.testing.v1 import AppTest

PAGE = "import dcpy.gde\\ndcpy.gde.setup()\\nfrom pages.launch.launch import job_page\\njob_page('promote')"
at = AppTest.from_string(PAGE, default_timeout=180).run()
at.selectbox(key="launch_promote_product").set_value(sys.argv[1]).run()
prefix = "launch_promote_build_"
listed = [b.key[len(prefix):] for b in at.button if b.key.startswith(prefix)]
at.button(key="launch_promote_build_" + sys.argv[2]).click().run()
at.text_input(key="launch_promote_summary").set_value(sys.argv[3]).run()
at.button(key="launch_promote_submit").click().run()
assert not at.exception, at.exception
print(json.dumps({
    "listed": listed,
    "run": at.session_state["launch_promote_last"].run_id,
    "success": [s.value for s in at.success],
}))
"""
_WAIT = """
import sys
from dcpy.lifecycle.launch import dagster
print(dagster.DagsterClient().wait(sys.argv[1], timeout=float(sys.argv[2]), poll=2).status)
"""
PROMOTE_TIMEOUT = 300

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


@pytest.fixture
def seeded_build(tools: Stack):
    """One uploaded build of template, and no drafts of its version."""
    drafts = f"{PRODUCT}/{BUILD_VERSION}/"
    build = f"builds/{PRODUCT}/{BUILD_ID}/"
    tools.clear_blob(PUBLISHING, drafts)
    tools.clear_blob(PUBLISHING, build)
    tools.exec(
        RUNNER, "python", "-c", _SEED_BUILD, PUBLISHING, f"{build}build/", BUILD_VERSION
    )
    yield BUILD_ID
    tools.clear_blob(PUBLISHING, drafts)
    tools.clear_blob(PUBLISHING, build)


def test_promote_from_the_page(tools: Stack, seeded_build: str):
    out = tools.exec(
        TOOLS, "python", "-c", _PROMOTE, PRODUCT, seeded_build, SUMMARY, workdir=QA_DIR
    ).stdout
    seen = json.loads(out.strip().splitlines()[-1])
    run_id = seen["run"]
    assert seeded_build in seen["listed"]
    assert any(run_id in s for s in seen["success"])

    status = tools.exec(
        TOOLS, "python", "-c", _WAIT, run_id, str(PROMOTE_TIMEOUT)
    ).stdout.strip()
    assert status == "SUCCESS", status
    draft = f"{PRODUCT}/{BUILD_VERSION}/draft/1-{SUMMARY}/"
    keys = tools.list_blob(PUBLISHING, draft)
    assert f"{draft}build/templatedb.csv" in keys, keys
    assert f"{draft}build/build_metadata.json" in keys, keys

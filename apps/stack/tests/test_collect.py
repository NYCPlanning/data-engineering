"""Products we don't build, per apps/dagster/SPEC.md (Distribution: Products we don't build): an
upload to the inbox, `recipes/inbox/published/<product>/<version>/`, makes the `inbox_uploads`
sensor launch `collect`, which collects it into a build and publishes that build with no draft,
recording the upload as its approval.

stack_collect_test is the stack's own test product (apps/stack/products/), linked into the
stack's PRODUCTS_DIR only. The runner collects an upload 5 seconds after its newest file
(DAGSTER_INBOX_SETTLE_SECONDS), so the test uploads every file at once."""

import json
import time

import pytest
from conftest import Stack

PRODUCT = "stack_collect_test"
VERSION = "20261201"
RECIPES = "recipes"
BUILDS = "builds"
PUBLISHING = "products"
UPLOAD = f"inbox/published/{PRODUCT}/{VERSION}/"
UPLOADER = "stack-test"
INBOX_SENSOR = "inbox_uploads"
MIRROR_SENSOR = "builds_mirror"
# Seconds to wait for the sensor to launch collect and the run to finish.
COLLECT_TIMEOUT = 300

# A product we don't build has no drafts asset: `drafts` is checked for no materializations.
ASSETS = {
    "builds": [PRODUCT, "builds"],
    "drafts": [PRODUCT, "drafts"],
    "published": [PRODUCT, "published"],
}

# The upload, laid out `{dataset}/{filename}`, and what the build and the published version hold:
# the upload as it is, and the build metadata. Hardcoded so a change shows.
UPLOADED = {
    f"{PRODUCT}/areas.csv": "id,name\n1,Area one\n",
    f"{PRODUCT}/areas_metadata.txt": "Areas, drawn elsewhere.\n",
}
BUILD_FILES = {*UPLOADED, "build_metadata.json"}

# Upload files with the uploader in their metadata, as an uploading tool would. The act, not a
# check.
_UPLOAD = """
import json, sys
from dcpy.utils import s3
bucket, prefix, uploader = sys.argv[1:4]
for path, body in json.loads(sys.stdin.read()).items():
    s3.client().put_object(
        Bucket=bucket, Key=prefix + path, Body=body.encode(), Metadata={"uploader": uploader}
    )
"""


def _materialized(stack: Stack, asset: str) -> list[str]:
    rows = stack.sql(
        "dagster",
        "select distinct partition from event_logs "
        "where dagster_event_type = 'ASSET_MATERIALIZATION' "
        f"and asset_key = '{json.dumps(ASSETS[asset])}' order by 1",
    )
    return [r[0] for r in rows]


def _collect_runs(stack: Stack) -> list[list[str]]:
    """Statuses of the collect runs the inbox sensor launched for the version."""
    return stack.sql(
        "dagster",
        "select r.status from runs r join run_tags t on t.run_id = r.run_id "
        "where t.key = 'dagster/run_key' "
        f"and t.value like 'collect:{PRODUCT}/{VERSION}/%'",
    )


@pytest.fixture
def cleared(stack: Stack) -> Stack:
    """Nothing uploaded, built, published or reported for the test product."""
    stack.clear_blob(RECIPES, f"inbox/published/{PRODUCT}/")
    stack.clear_blob(BUILDS, f"{PRODUCT}/")
    stack.clear_blob(PUBLISHING, f"{PRODUCT}/")
    # A mirror tick that listed the stores before they were cleared would report what was
    # there after the wipe below: wait for one that started after.
    stack.wait_for_ticks(MIRROR_SENSOR)
    stack.wipe(*("/".join(ASSETS[a]) for a in ("builds", "published")))
    stack.sql(
        "dagster",
        f"delete from dynamic_partitions where partitions_def_name like '{PRODUCT}\\_\\_%'",
    )
    # The sensor launches collect once per run key; forget earlier ones, and any left in flight.
    stack.sql(
        "dagster",
        "delete from runs where run_id in (select run_id from run_tags "
        f"where key = 'dagster/run_key' and value like 'collect:{PRODUCT}/%')",
    )
    return stack


def test_inbox_upload_is_collected_and_published(cleared: Stack):
    stack = cleared

    # GIS's upload: the sensor collects it into a build and publishes that build
    stack.python(_UPLOAD, RECIPES, UPLOAD, UPLOADER, input=json.dumps(UPLOADED))
    deadline = time.time() + COLLECT_TIMEOUT
    while time.time() < deadline and _collect_runs(stack) != [["SUCCESS"]]:
        time.sleep(1)
    assert _collect_runs(stack) == [["SUCCESS"]]

    # the build: the upload as it is, in the builds bucket, reported as a partition
    builds = {k.split("/")[1] for k in stack.list_blob(BUILDS, f"{PRODUCT}/")}
    assert len(builds) == 1, builds
    build_id = builds.pop()
    assert build_id.endswith(f"-{VERSION}")
    prefix = f"{PRODUCT}/{build_id}/build/"
    assert {
        k.removeprefix(prefix) for k in stack.list_blob(BUILDS, prefix)
    } == BUILD_FILES
    assert build_id in _materialized(stack, "builds")

    # published straight from the build: no draft, the upload its approval
    published = f"{PRODUCT}/{VERSION}/published/build/"
    assert {
        k.removeprefix(published) for k in stack.list_blob(PUBLISHING, f"{PRODUCT}/")
    } == BUILD_FILES
    for path, content in UPLOADED.items():
        assert stack.read_blob(PUBLISHING, f"{published}{path}") == content
    assert _materialized(stack, "published") == [VERSION]
    assert _materialized(stack, "drafts") == []
    md = json.loads(stack.read_blob(PUBLISHING, f"{published}build_metadata.json"))
    assert (md["version"], md["build_id"]) == (VERSION, build_id)
    approval = md["approval"]
    assert approval["approver"] == UPLOADER
    assert approval["link"] == f"s3://{RECIPES}/{UPLOAD}"
    assert (approval["product"], approval["version"], approval["revision"]) == (
        PRODUCT,
        VERSION,
        None,
    )

    # later ticks launch nothing more: the version is published
    stack.wait_for_ticks(INBOX_SENSOR, n=2)
    assert _collect_runs(stack) == [["SUCCESS"]]

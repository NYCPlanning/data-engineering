"""Products made elsewhere, per apps/dagster/SPEC.md (Distribution: Products made elsewhere): an
upload to the inbox, `recipes/inbox/<product>/<version>/` (the private store, edm.private), makes
the `inbox_uploads` sensor launch `build`, whose recipe's input is the upload: its transform
copies the upload into the build output, and its package stage copies each file into the
dataset's package. Its recipe says `publish: {review: false}`, so the build job then publishes
it, with no draft, the uploader recorded as its approval.

stack_handed_over_test is the stack's own test product (apps/stack/products/), linked into the
stack's PRODUCTS_DIR only. The runner builds an upload 5 seconds after its newest file
(DAGSTER_INBOX_SETTLE_SECONDS), so the test uploads every file at once."""

import json
import time

import pytest
from conftest import Stack

PRODUCT = "stack_handed_over_test"
VERSION = "20261201"
RECIPES = "recipes"
BUILDS = "builds"
PUBLISHING = "products"
UPLOADER = "stack-test"
UPLOAD = f"inbox/{PRODUCT}/{VERSION}/"
INBOX_SENSOR = "inbox_uploads"
MIRROR_SENSOR = "builds_mirror"
# Seconds to wait for the sensor to launch the build and the run to finish.
BUILD_TIMEOUT = 300
ASSETS = {
    "builds": [PRODUCT, "builds"],
    "drafts": [PRODUCT, "drafts"],
    "published": [PRODUCT, "published"],
}

# The upload, laid out `{dataset}/{filename}`, and what the build's output and its package hold.
# Hardcoded so a change shows.
UPLOADED = {
    f"{PRODUCT}/areas.csv": "id,name\n1,Area one\n",
    f"{PRODUCT}/areas_metadata.txt": "Areas, drawn elsewhere.\n",
}
PACKAGED = {
    f"{PRODUCT}/dataset_files/areas.csv": UPLOADED[f"{PRODUCT}/areas.csv"],
    f"{PRODUCT}/attachments/areas_metadata.txt": UPLOADED[
        f"{PRODUCT}/areas_metadata.txt"
    ],
}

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


def _upload_runs(stack: Stack) -> list[list[str]]:
    """Statuses of the build runs the inbox sensor launched for the version."""
    return stack.sql(
        "dagster",
        "select r.status from runs r join run_tags t on t.run_id = r.run_id "
        "where t.key = 'dagster/run_key' "
        f"and t.value like 'upload:{PRODUCT}/{VERSION}/%'",
    )


@pytest.fixture
def cleared(stack: Stack) -> Stack:
    """Nothing uploaded, built, published or reported for the test product."""
    stack.clear_blob(RECIPES, f"inbox/{PRODUCT}/")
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
    # The sensor launches a build once per run key; forget earlier ones, and any left in flight.
    stack.sql(
        "dagster",
        "delete from runs where run_id in (select run_id from run_tags "
        f"where key = 'dagster/run_key' and value like 'upload:{PRODUCT}/%')",
    )
    return stack


def test_inbox_upload_is_built_and_published(cleared: Stack):
    stack = cleared

    # GIS's upload: the sensor launches its build
    stack.python(_UPLOAD, RECIPES, UPLOAD, UPLOADER, input=json.dumps(UPLOADED))
    deadline = time.time() + BUILD_TIMEOUT
    while time.time() < deadline and _upload_runs(stack) != [["SUCCESS"]]:
        time.sleep(1)
    assert _upload_runs(stack) == [["SUCCESS"]]

    # the build, of the uploaded version, reported as a partition
    builds = {k.split("/")[1] for k in stack.list_blob(BUILDS, f"{PRODUCT}/")}
    assert len(builds) == 1, builds
    build_id = builds.pop()
    assert build_id.endswith(f"-{VERSION}")
    assert build_id in _materialized(stack, "builds")

    # its output holds the upload as it is, and its package each file
    root = f"{PRODUCT}/{build_id}/"
    for path, content in UPLOADED.items():
        assert stack.read_blob(BUILDS, f"{root}build/{path}") == content
    package = f"{root}package/"
    assert {k.removeprefix(package) for k in stack.list_blob(BUILDS, package)} == set(
        PACKAGED
    )
    for path, content in PACKAGED.items():
        assert stack.read_blob(BUILDS, f"{package}{path}") == content
    # a build's own metadata gets its build id when it's published (or promoted)
    md = json.loads(stack.read_blob(BUILDS, f"{root}build/build_metadata.json"))
    assert md["version"] == VERSION

    # published by the same run, with no draft: the whole build, the uploader its approval
    published = f"{PRODUCT}/{VERSION}/published/"
    for path, content in UPLOADED.items():
        assert stack.read_blob(PUBLISHING, f"{published}build/{path}") == content
    for path, content in PACKAGED.items():
        assert stack.read_blob(PUBLISHING, f"{published}package/{path}") == content
    assert _materialized(stack, "published") == [VERSION]
    assert _materialized(stack, "drafts") == []
    md = json.loads(
        stack.read_blob(PUBLISHING, f"{published}build/build_metadata.json")
    )
    assert (md["version"], md["build_id"]) == (VERSION, build_id)
    approval = md["approval"]
    assert approval["approver"] == UPLOADER
    assert approval["link"] == f"edm.private:{PRODUCT}/{VERSION}"
    assert approval["revision"] is None

    # later ticks launch nothing more: the version is published
    stack.wait_for_ticks(INBOX_SENSOR, n=2)
    assert _upload_runs(stack) == [["SUCCESS"]]

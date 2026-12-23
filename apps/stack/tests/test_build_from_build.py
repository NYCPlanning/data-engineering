"""A build from an earlier build, per apps/dagster/SPEC.md (Product builds): template's `build`
job, launched with `from_build: <build id>`, starts from that build's folder in the builds
bucket instead of planning, loading and transforming. Its package and QA run again with the
current recipe and product metadata, and it uploads and reports as a new build of the same
version, its build_metadata.json naming the build it's from.

Builds template once, then again from that build. Leaves other template builds alone: it
tells its own builds apart by listing before and after each run."""

import json
import time

from conftest import RUNNER, Stack

PRODUCT = "template"
VERSION = "24Q3"
BUILDS = "builds"
BUILD_DATABASE = "template"
# Seconds to wait for the runner's clock to pass the first build's minute: build ids are to the
# minute, and a build from a build of the same minute would get its id.
CLOCK_TIMEOUT = 70

# {key under the prefix: md5 of its content}, read in the runner.
_DIGESTS = """
import hashlib, json, sys
from dcpy.utils import s3
bucket, prefix = sys.argv[1], sys.argv[2]
client = s3.client()
found = {}
for page in client.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix):
    for o in page.get("Contents", []):
        body = client.get_object(Bucket=bucket, Key=o["Key"])["Body"].read()
        found[o["Key"].removeprefix(prefix)] = hashlib.md5(body).hexdigest()
print(json.dumps(found))
"""

# What a build from a build writes anew in its build/: everything else is the earlier build's.
REWRITTEN = {"build_metadata.json", "recipe.lock.yml"}


def _build(stack: Stack, request: dict) -> tuple[str, str]:
    """Runs the build job for the request; (run id, the build id it uploaded)."""
    before = _builds(stack)
    config = {"ops": {"build_request": {"config": {"request": request}}}}
    run_id = stack.execute_job("build", config, tags={"product": PRODUCT})
    [build_id] = _builds(stack) - before
    return run_id, build_id


def _builds(stack: Stack) -> set[str]:
    return {k.split("/")[1] for k in stack.list_blob(BUILDS, f"{PRODUCT}/")}


def _digests(stack: Stack, build_id: str, stage: str) -> dict[str, str]:
    prefix = f"{PRODUCT}/{build_id}/{stage}/"
    return json.loads(stack.python(_DIGESTS, BUILDS, prefix))


def _steps(stack: Stack, run_id: str) -> dict[str, str]:
    """{step: STEP_SUCCESS or STEP_SKIPPED} of a run."""
    rows = stack.sql(
        "dagster",
        "select step_key, dagster_event_type from event_logs where run_id = "
        f"'{run_id}' and dagster_event_type in ('STEP_SUCCESS', 'STEP_SKIPPED')",
    )
    return dict((step, event) for step, event in rows)


def _metadata(stack: Stack, build_id: str) -> dict:
    return json.loads(
        stack.read_blob(BUILDS, f"{PRODUCT}/{build_id}/build/build_metadata.json")
    )


def _wait_for_the_next_minute(stack: Stack, build_id: str) -> None:
    started = build_id.split("-")[0]
    deadline = time.time() + CLOCK_TIMEOUT
    while time.time() < deadline:
        now = stack.exec(RUNNER, "date", "+%Y%m%dT%H%M").stdout.strip()
        if now > started:
            return
        time.sleep(2)
    raise AssertionError(f"The runner's clock didn't pass {started}")


def test_build_from_a_build(stack: Stack):
    first_run, source = _build(stack, {"product": PRODUCT})
    assert source.endswith(f"-{VERSION}")
    assert _steps(stack, first_run)["transform"] == "STEP_SUCCESS"
    assert _steps(stack, first_run)["from_build"] == "STEP_SKIPPED"

    _wait_for_the_next_minute(stack, source)
    run_id, build_id = _build(stack, {"product": PRODUCT, "from_build": source})

    # a new build of the same version
    assert build_id != source
    assert build_id.endswith(f"-{VERSION}")
    # with no plan, load or transform: the request takes the from_build branch
    steps = _steps(stack, run_id)
    assert {s: steps[s] for s in ("plan", "load", "transform")} == {
        s: "STEP_SKIPPED" for s in ("plan", "load", "transform")
    }
    for step in ("build_request", "from_build", "package", "qa", "upload"):
        assert steps[step] == "STEP_SUCCESS", step
    # nothing loaded: the build has no schema in template's build database
    schema = f"{PRODUCT}_{build_id}".lower().replace("-", "_")
    assert stack.sql(
        BUILD_DATABASE, f"select count(*) from pg_tables where schemaname = '{schema}'"
    ) == [["0"]]

    # the same build/, but for its metadata and lock file
    source_build = _digests(stack, source, "build")
    build = _digests(stack, build_id, "build")
    assert build.keys() == source_build.keys()
    assert "parquet/templatedb.parquet" in build
    for name in build.keys() - REWRITTEN:
        assert build[name] == source_build[name], name
    # packaged again, into the same files
    package = _digests(stack, build_id, "package")
    assert package.keys() == _digests(stack, source, "package").keys()
    assert "template/dataset_files/templatedb.csv" in package
    # its plan: the lock file
    assert set(_digests(stack, build_id, "plan")) == {"recipe.lock.yml"}

    # its metadata names the build it's from, and carries that build's dbt results
    metadata = _metadata(stack, build_id)
    source_metadata = _metadata(stack, source)
    assert metadata["from_build"] == source
    assert metadata["recipe"]["build_name"] == build_id
    assert metadata["version"] == VERSION
    assert metadata["dbt_nodes"] == source_metadata["dbt_nodes"]
    assert metadata["recipe"]["inputs"] == source_metadata["recipe"]["inputs"]
    assert source_metadata.get("from_build") is None

    # reported like any build, as a partition of template/builds, with the build it's from
    reported = stack.sql(
        "dagster",
        "select partition, event from event_logs "
        "where dagster_event_type = 'ASSET_MATERIALIZATION' "
        f"and asset_key = '{json.dumps([PRODUCT, 'builds'])}' and run_id = '{run_id}'",
    )
    [[partition, event]] = reported
    assert partition == build_id
    assert source in event

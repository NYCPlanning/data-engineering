"""Builds -> distribute, per apps/dagster/SPEC.md: template's `build` job uploads a build, its
package stage's dataset folders among it, and reports it, `promote` makes it a draft and
requests its review, an approval through the stack's approvals source makes the approvals sensor
launch `publish`, which copies the build's packages with the rest and reports each as a
partition of its dataset's package asset, and the auto_distribute sensor launches `distribute`,
which pushes the published package to the stack's blob storage and SFTP server (template's
destinations without `auto: false`), leaving a distribution receipt per push. A package the
mirror reports isn't distributed.

template's inputs are in the seed (see apps/stack/README.md). Its recipe pins version 24Q3. Its
build database, `template`, comes from dcpy/gde/postgres_schemas.yml, not its recipe. The build
run's lifecycle data dir is gone once the run is over, and its inputs stay in the input cache."""

import json
import time

import pytest
from conftest import RUNNER, Stack

PRODUCT = "template"
BUILD_DATABASE = "template"
DATASET = "template"
VERSION = "24Q3"
REVISION = "1"
PUBLISHING = "products"
BUILDS = "builds"
DESTINATION = "stack-destination"
APPROVER = "stack-test"
# Seconds to wait for the approvals sensor to launch publish and the run to finish.
PUBLISH_TIMEOUT = 300
MIRROR_SENSOR = "builds_mirror"
AUTO_DISTRIBUTE_SENSOR = "auto_distribute"
# Seconds to wait for auto_distribute to launch distribute and the run to finish, and for the
# mirror to come round to template.
DISTRIBUTE_TIMEOUT = 300
MIRROR_TIMEOUT = 180
# A version only the mirror reports a package for.
MIRRORED_VERSION = "24Q4"
# The runner's lifecycle dirs (docker-compose.yml): each run's own, and the input cache.
RUN_DIRS_SENSOR = "lifecycle_run_dirs"
RUN_DIRS = "/tmp/dcpy-lifecycle/runs"
INPUT_CACHE = "/tmp/dcpy-lifecycle/cache"
# template's inputs (its recipe.yml)
INPUTS = {
    "nypl_libraries",
    "bpl_libraries",
    "qpl_libraries",
    "dpr_parksproperties",
    "dpr_greenthumb",
    "lpc_landmarks",
    "dcp_boroboundaries_wi",
    "template_curves",
}

# The datasets template's recipe packages in its build: each has a package asset.
PACKAGED = [
    "template",
    "template_by_borough",
    "template_curves",
    "template_curves_linear",
]

ASSETS = {
    "builds": [PRODUCT, "builds"],
    "drafts": [PRODUCT, "drafts"],
    "published": [PRODUCT, "published"],
    "package": [PRODUCT, f"{DATASET}.package"],
    **{f"{d}.package": [PRODUCT, f"{d}.package"] for d in PACKAGED if d != DATASET},
    "stack_blob": [PRODUCT, f"{DATASET}.stack_blob"],
    "stack_sftp": [PRODUCT, f"{DATASET}.stack_sftp"],
}

# What the build uploads to builds/template/<build id>/build/ (the builds bucket), hardcoded so
# a change shows.
BUILD_FILES = {
    "build_metadata.json",
    "recipe.lock.yml",
    "source_data_versions.csv",
    "output.zip",
    "attachments/source_data_versions.csv",
    "attachments/data_dictionary.yml",
    "attachments/data_dictionary.pdf",
    "attachments/data_dictionary.xlsx",
    "attachments/data_dictionary.html",
    "dataset_files/templatedb.csv",
    "dataset_files/templatedb.parquet",
    "dataset_files/templatedb_points.shp.zip",
    "dataset_files/templatedb_polygons.zip",
    "dataset_files/templatedb.zip",
    "dataset_files/templatedb.gpkg",
    "diagnostics/dbt.zip",
    # exports.tables: the package stage's inputs
    "parquet/templatedb.parquet",
    "parquet/templatedb_points.parquet",
    "parquet/templatedb_polygons.parquet",
    "parquet/templatedb_boroughs.parquet",
    # curved tables, each with its arcs
    "parquet/templatedb_curve_lines.parquet",
    "parquet/templatedb_curve_lines.arcs.parquet",
    "parquet/templatedb_curve_polygons.parquet",
    "parquet/templatedb_curve_polygons.arcs.parquet",
}

# What the build's package stage uploads to builds/template/<build id>/package/: a folder per
# dataset in the recipe's package section. template's files matched in its product metadata
# go where it says (source_data_versions.csv is an attachment), and the dataset gets its OTI
# data dictionary and packaged metadata; template_by_borough has no product metadata. The
# curves' two variants: template_curves (an FGDB re-curved from the arcs, and the lines as a
# shapefile) and template_curves_linear (both as shapefiles).
PACKAGE_FILES = {
    "template/attachments/data_dictionary.xlsx",
    "template/attachments/source_data_versions.csv",
    "template/dataset_files/templatedb.csv",
    "template/dataset_files/templatedb.gdb.zip",
    "template/dataset_files/templatedb.parquet",
    "template/dataset_files/templatedb_boroughs.csv.zip",
    "template/dataset_files/templatedb_points.shp.zip",
    "template/packaged_metadata.yml",
    "template_by_borough/attachments/readme.txt",
    "template_by_borough/dataset_files/templatedb_boroughs.csv.zip",
    "template_by_borough/dataset_files/templatedb_boroughs.dat",
    "template_curves/attachments/data_dictionary.xlsx",
    "template_curves/dataset_files/template_curves.gdb.zip",
    "template_curves/dataset_files/templatedb_curve_lines.shp.zip",
    "template_curves/packaged_metadata.yml",
    "template_curves_linear/attachments/data_dictionary.xlsx",
    "template_curves_linear/dataset_files/templatedb_curve_lines.shp.zip",
    "template_curves_linear/dataset_files/templatedb_curve_polygons.shp.zip",
    "template_curves_linear/packaged_metadata.yml",
}

# The curved input (products/template/tests/test_data/curves/): {layer: (features, curved,
# arcs)}. Its packaged FGDB layers must have the same, read back through the curve library.
CURVED_LAYERS = {"curve_lines": [4, 3, 4], "curve_polygons": [3, 2, 3]}

# Download the curves' packages from the builds bucket and describe them: each FGDB layer's
# (features, curved, arcs), geometry types and documentation title, and each shapefile's
# geometry types and .shp.xml title. Runs in the runner, which has GDAL; prints JSON.
_INSPECT_CURVES = """
import json, sys, tempfile, zipfile
from pathlib import Path
import pyogrio
from pyogrio.raw import read_arrow
from dcpy.geospatial.curves.layer import layer_to_parquet
from dcpy.geospatial.shapefile_metadata import Metadata
from dcpy.utils import s3

bucket, prefix = sys.argv[1:3]
tmp = Path(tempfile.mkdtemp())
client = s3.client()
for page in client.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix):
    for o in page.get("Contents", []):
        path = tmp / o["Key"].removeprefix(prefix)
        path.parent.mkdir(parents=True, exist_ok=True)
        client.download_file(bucket, o["Key"], str(path))

def types(path, layer=None):
    meta, table = read_arrow(path, layer=layer)
    geoms = table.column(meta.get("geometry_name") or "wkb_geometry").to_pylist()
    return sorted({int.from_bytes(w[1:5], "little") for w in geoms})

found = {"gdb": {}, "shapefiles": {}}
gdb = f"/vsizip/{tmp}/template_curves/dataset_files/template_curves.gdb.zip/template_curves.gdb"
found["gdb_layers"] = [name for name, _ in pyogrio.list_layers(gdb)]
for layer in found["gdb_layers"]:
    xml = pyogrio.read_dataframe(gdb, sql=f"GetLayerMetadata {layer}").iloc[0, 0]
    entry = {"title": Metadata.from_xml(xml).data_id_info.id_citation.res_title}
    if layer.startswith("curve_"):
        n, stats = layer_to_parquet(gdb, layer, tmp / f"{layer}.parquet", tmp / f"{layer}.arcs.parquet")
        entry |= {"counts": [n, stats.curved, stats.arcs], "types": types(gdb, layer)}
    found["gdb"][layer] = entry
for shp in sorted(tmp.glob("template_curves*/dataset_files/*.shp.zip")):
    with zipfile.ZipFile(shp) as zf:
        [xml] = [n for n in zf.namelist() if n.endswith(".shp.xml")]
        title = Metadata.from_xml(zf.read(xml).decode()).data_id_info.id_citation.res_title
    key = f"{shp.parent.parent.name}/{shp.name}"
    found["shapefiles"][key] = {"title": title, "types": types(f"/vsizip/{shp}")}
print(json.dumps(found))
"""

# Pull a file back through the connector that pushed it, and print it. The act, not a check.
_PULL = """
import contextlib, sys, tempfile
from pathlib import Path
import dcpy.gde
from dcpy.lifecycle.connector_registry import connectors
dcpy.gde.setup()
name, key = sys.argv[1:3]
path = Path(tempfile.mkdtemp()) / Path(key).name
with contextlib.redirect_stdout(sys.stderr):  # progress bars
    connectors[name].pull(key, destination_path=path)
sys.stdout.write(path.read_text())
"""


def _execute(stack: Stack, job: str, op: str, request: dict) -> str:
    """Returns the run id."""
    config = {"ops": {op: {"config": {"request": request}}}}
    return stack.execute_job(job, config, tags={"product": PRODUCT})


def _materialized(stack: Stack, asset: str) -> list[str]:
    rows = stack.sql(
        "dagster",
        "select distinct partition from event_logs "
        "where dagster_event_type = 'ASSET_MATERIALIZATION' "
        f"and asset_key = '{json.dumps(ASSETS[asset])}' order by 1",
    )
    return [r[0] for r in rows]


def _reported_by(stack: Stack, asset: str, run_id: str) -> list[list[str]]:
    """(partition, event) of the asset's materializations a run reported."""
    return stack.sql(
        "dagster",
        "select partition, event from event_logs "
        "where dagster_event_type = 'ASSET_MATERIALIZATION' "
        f"and asset_key = '{json.dumps(ASSETS[asset])}' and run_id = '{run_id}'",
    )


def _distribute_runs(stack: Stack, version: str = "%") -> list[list[str]]:
    """(run id, status) of the distribute runs auto_distribute launched for template."""
    return stack.sql(
        "dagster",
        "select r.run_id, r.status from runs r join run_tags t on t.run_id = r.run_id "
        "where t.key = 'dagster/run_key' "
        f"and t.value like 'distribute:{PRODUCT}/{version}/%' order by r.id",
    )


def _publish_run_ids(stack: Stack) -> list[list[str]]:
    """(run id, status) of the publish runs the approvals sensor launched for the draft."""
    return stack.sql(
        "dagster",
        "select r.run_id, r.status from runs r join run_tags t on t.run_id = r.run_id "
        "where t.key = 'dagster/run_key' "
        f"and t.value = 'publish:{PRODUCT}/{VERSION}/{REVISION}'",
    )


def _publish_runs(stack: Stack) -> list[list[str]]:
    """Statuses of the publish runs the approvals sensor launched for the draft."""
    return stack.sql(
        "dagster",
        "select r.status from runs r join run_tags t on t.run_id = r.run_id "
        "where t.key = 'dagster/run_key' "
        f"and t.value = 'publish:{PRODUCT}/{VERSION}/{REVISION}'",
    )


def _runner_ls(stack: Stack, path: str) -> set[str]:
    """What's in a folder on the runner; nothing if it isn't there."""
    out = stack.exec(RUNNER, "sh", "-c", f"ls -1 {path} 2>/dev/null || true")
    return set(out.stdout.split())


def _metadata(stack: Stack, bucket: str, prefix: str) -> dict:
    return json.loads(stack.read_blob(bucket, f"{prefix}/build/build_metadata.json"))


@pytest.fixture
def cleared(stack: Stack) -> Stack:
    """Nothing built, drafted, published, approved, distributed or reported for template."""
    stack.clear_blob(BUILDS, f"{PRODUCT}/")
    stack.clear_blob(PUBLISHING, f"{PRODUCT}/")
    # from before builds had a bucket of their own
    stack.clear_blob(PUBLISHING, f"builds/{PRODUCT}/")
    stack.clear_blob(DESTINATION, f"{PRODUCT}/")
    stack.clear_blob(DESTINATION, f"approvals/{PRODUCT}/")
    stack.clear_blob(DESTINATION, f"reviews/{PRODUCT}/")
    stack.exec("sftp-server", "rm", "-rf", f"/home/dedev/upload/{PRODUCT}")
    # A mirror tick that listed the store before it was cleared would report what was there
    # after the wipe below: wait for one that started after.
    stack.wait_for_ticks(MIRROR_SENSOR)
    stack.wipe(*("/".join(k) for k in ASSETS.values()))
    stack.sql(
        "dagster",
        f"delete from dynamic_partitions where partitions_def_name like '{PRODUCT}\\_\\_%'",
    )
    # Runs left in flight by an earlier, interrupted test hold template's slot (one run per
    # product at a time, dagster.yaml), so a queued publish would never start.
    stack.sql(
        "dagster",
        "delete from runs where status in ('QUEUED', 'STARTING', 'STARTED') and run_id in "
        f"(select run_id from run_tags where key = 'product' and value = '{PRODUCT}')",
    )
    # The approvals and auto_distribute sensors launch once per run key; forget earlier ones.
    for job in ("publish", "distribute"):
        stack.sql(
            "dagster",
            "delete from runs where run_id in (select run_id from run_tags "
            f"where key = 'dagster/run_key' and value like '{job}:{PRODUCT}/%')",
        )
    return stack


def test_build_promote_approve_publish_distribute(cleared: Stack):
    stack = cleared

    # build: every stage, uploaded to the builds bucket (at its root, nothing in products) and
    # reported as a partition of template/builds
    build_run = _execute(stack, "build", "build_request", {"product": PRODUCT})
    builds = {k.split("/")[1] for k in stack.list_blob(BUILDS, f"{PRODUCT}/")}
    assert not stack.list_blob(PUBLISHING, f"builds/{PRODUCT}/")
    assert len(builds) == 1, builds
    build_id = builds.pop()
    assert build_id.endswith(f"-{VERSION}")
    # loaded and transformed in template's build database, named by postgres_schemas.yml
    schema = f"{PRODUCT}_{build_id}".lower().replace("-", "_")
    assert stack.sql(
        BUILD_DATABASE, f"select count(*) from pg_tables where schemaname = '{schema}'"
    ) != [["0"]]
    prefix = f"{PRODUCT}/{build_id}/build/"
    assert {
        k.removeprefix(prefix) for k in stack.list_blob(BUILDS, prefix)
    } == BUILD_FILES
    # the package stage: a folder per dataset, from the build's parquet
    package_prefix = f"{PRODUCT}/{build_id}/package/"
    assert {
        k.removeprefix(package_prefix) for k in stack.list_blob(BUILDS, package_prefix)
    } == PACKAGE_FILES
    readme = stack.read_blob(
        BUILDS, f"{package_prefix}template_by_borough/attachments/readme.txt"
    )
    assert readme.startswith("template_by_borough: places by borough")
    # the curves: re-curved in the FGDB, every arc back, each layer documented; linear in the
    # shapefiles, each with its .shp.xml
    curves = json.loads(stack.python(_INSPECT_CURVES, BUILDS, package_prefix))
    assert curves["gdb_layers"] == [
        "curve_lines",
        "curve_polygons",
        "templatedb_points",
    ]
    for layer, counts in CURVED_LAYERS.items():
        assert curves["gdb"][layer]["counts"] == counts, layer
    # MultiCurve (11) / MultiSurface (12) beside the straight features' 5 / 6
    assert curves["gdb"]["curve_lines"]["types"] == [5, 11]
    assert curves["gdb"]["curve_polygons"]["types"] == [6, 12]
    assert {layer: d["title"] for layer, d in curves["gdb"].items()} == {
        "curve_lines": "Template DB Curved Lines",
        "curve_polygons": "Template DB Curved Polygons",
        "templatedb_points": "Template DB Places",
    }
    # (Multi)LineString 2/5 and (Multi)Polygon 3/6: GDAL reads a one-part shape as single
    linear = {"lines": {2, 5}, "polygons": {3, 6}}
    assert {k: d["title"] for k, d in curves["shapefiles"].items()} == {
        "template_curves/templatedb_curve_lines.shp.zip": "Template DB Curved Lines (linear)",
        "template_curves_linear/templatedb_curve_lines.shp.zip": "Template DB Curved Lines (linear)",
        "template_curves_linear/templatedb_curve_polygons.shp.zip": "Template DB Curved Polygons (linear)",
    }
    for key, d in curves["shapefiles"].items():
        family = "lines" if "curve_lines" in key else "polygons"
        assert set(d["types"]) <= linear[family], (key, d["types"])
    # the plan: the lock file, beside the build's stages
    plan = f"{PRODUCT}/{build_id}/plan/"
    assert {k.removeprefix(plan) for k in stack.list_blob(BUILDS, plan)} == {
        "recipe.lock.yml"
    }
    # `in`, not ==: a mirror tick that listed before the fixture cleared the store can still
    # report an earlier build after the wipe
    assert build_id in _materialized(stack, "builds")
    # dbt's per-node results are in the build metadata
    nodes = _metadata(stack, BUILDS, f"{PRODUCT}/{build_id}")["dbt_nodes"]
    assert any(n["unique_id"].startswith("model.") for n in nodes)
    assert all(n["status"] in {"success", "pass"} for n in nodes), nodes
    # the run's lifecycle data dir is deleted once it's over; its inputs stay in the cache
    stack.wait_for_ticks(RUN_DIRS_SENSOR)
    assert build_run not in _runner_ls(stack, RUN_DIRS)
    assert _runner_ls(stack, INPUT_CACHE) >= INPUTS

    # promote: the whole build, as draft revision 1
    _execute(
        stack, "promote", "promote_build", {"product": PRODUCT, "build_id": build_id}
    )
    draft = f"{PRODUCT}/{VERSION}/draft/{REVISION}"
    assert f"{draft}/build/dataset_files/templatedb.csv" in stack.list_blob(
        PUBLISHING, f"{draft}/"
    )
    assert f"{VERSION}/{REVISION}" in _materialized(stack, "drafts")
    # and its review requested from the stack's approvals source (GitHub's QA issue at DCP)
    review = json.loads(
        stack.read_blob(DESTINATION, f"reviews/{PRODUCT}/{VERSION}/{REVISION}.json")
    )
    assert review["location"] == f"{PUBLISHING}/{draft}/"
    assert review["build_id"] == build_id

    # approve: the approvals sensor launches publish, which records the approval
    stack.dcpy(
        "lifecycle", "approvals", "approve", PRODUCT, VERSION, REVISION,
        "--approver", APPROVER,
    )  # fmt: skip
    published = f"{PRODUCT}/{VERSION}/published"
    deadline = time.time() + PUBLISH_TIMEOUT
    while time.time() < deadline and _publish_runs(stack) != [["SUCCESS"]]:
        time.sleep(1)
    assert _publish_runs(stack) == [["SUCCESS"]]
    assert VERSION in _materialized(stack, "published")
    approval = _metadata(stack, PUBLISHING, published)["approval"]
    assert approval["approver"] == APPROVER
    assert (approval["product"], approval["version"], approval["revision"]) == (
        PRODUCT,
        VERSION,
        REVISION,
    )

    # the build's packages, published with the rest, each reported by the publish run as its
    # dataset's package asset
    [[publish_run, _]] = _publish_run_ids(stack)
    package_root = f"{published}/package/"
    assert {
        k.removeprefix(package_root) for k in stack.list_blob(PUBLISHING, package_root)
    } == PACKAGE_FILES
    package = f"{package_root}{DATASET}/"
    for dataset in PACKAGED:
        asset = "package" if dataset == DATASET else f"{dataset}.package"
        [[partition, event]] = _reported_by(stack, asset, publish_run)
        assert partition == VERSION
        assert f"{package_root}{dataset}" in event
    # nothing is packaged after publish
    assert not stack.list_blob(PUBLISHING, f"{PRODUCT}/{VERSION}/packages/")

    # distribute: auto_distribute launches it once, for template (the only packaged dataset
    # with destinations), to the stack's blob storage and SFTP server, the destinations
    # without `auto: false`
    deadline = time.time() + DISTRIBUTE_TIMEOUT
    while time.time() < deadline and [
        status for _, status in _distribute_runs(stack)
    ] != ["SUCCESS"]:
        time.sleep(1)
    [[distribute_run, status]] = _distribute_runs(stack)
    assert status == "SUCCESS"
    assert _distribute_runs(stack, VERSION) == [[distribute_run, status]]
    # a receipt per push, each reported by the run as its destination's asset
    for destination in ["stack_blob", "stack_sftp"]:
        receipts = stack.list_blob(
            PUBLISHING,
            f"{PRODUCT}/{VERSION}/distribution/receipts/{DATASET}.{destination}/",
        )
        assert len(receipts) == 1, receipts
        receipt = json.loads(stack.read_blob(PUBLISHING, receipts[0]))
        assert receipt["destination_id"] == destination
        assert receipt["package"] == package.rstrip("/")
        [[partition, event]] = _reported_by(stack, destination, distribute_run)
        assert partition == VERSION
        assert receipts[0] in event
    assert _materialized(stack, "stack_blob") == [VERSION]
    assert _materialized(stack, "stack_sftp") == [VERSION]
    blob_prefix = f"{PRODUCT}/{VERSION}/{DATASET}/"
    assert stack.list_blob(DESTINATION, blob_prefix) == [
        f"{blob_prefix}source_data_versions.csv",
        f"{blob_prefix}templatedb.csv",
    ]
    assert stack.list_sftp(f"upload/{PRODUCT}") == [
        f"upload/{PRODUCT}/{VERSION}/templatedb.csv"
    ]

    # each destination's file pulls back through its connector, as packaged and published
    csv = stack.read_blob(PUBLISHING, f"{package}dataset_files/templatedb.csv")
    assert csv.count("\n") > 1
    for connector, key in [
        ("stack.blob", f"{blob_prefix}templatedb.csv"),
        ("stack.sftp", f"upload/{PRODUCT}/{VERSION}/templatedb.csv"),
    ]:
        pulled = stack.python(_PULL, connector, key)
        assert pulled == csv, connector

    # A package written outside Dagster (a published version copied in): the mirror reports
    # it, auto_distribute launches nothing for it.
    mirrored = f"{PRODUCT}/{MIRRORED_VERSION}/published/package/{DATASET}"
    stack.put_blob(PUBLISHING, f"{mirrored}/packaged_metadata.yml", "id: template\n")
    deadline = time.time() + MIRROR_TIMEOUT
    while time.time() < deadline and MIRRORED_VERSION not in _materialized(
        stack, "package"
    ):
        time.sleep(1)
    assert _materialized(stack, "package") == [VERSION, MIRRORED_VERSION]
    stack.wait_for_ticks(AUTO_DISTRIBUTE_SENSOR, n=2)
    assert _distribute_runs(stack, MIRRORED_VERSION) == []
    # and still one distribute run for the package the job wrote
    assert len(_distribute_runs(stack)) == 1


# The patch an approved newer draft of 24Q3 publishes as (24Q3's next patch).
PATCH = "24Q3.1"
APPROVALS_SENSOR = "approved_drafts"
# Seconds to wait for the runner's clock to pass a build's minute: build ids are to the minute.
CLOCK_TIMEOUT = 70


def _publish_statuses(stack: Stack, revision: str) -> list[str]:
    """Statuses of the publish runs the approvals sensor launched for a draft revision."""
    rows = stack.sql(
        "dagster",
        "select r.status from runs r join run_tags t on t.run_id = r.run_id "
        "where t.key = 'dagster/run_key' "
        f"and t.value = 'publish:{PRODUCT}/{VERSION}/{revision}'",
    )
    return [r[0] for r in rows]


def _approve_and_wait(stack: Stack, revision: str) -> None:
    stack.dcpy(
        "lifecycle", "approvals", "approve", PRODUCT, VERSION, revision,
        "--approver", APPROVER,
    )  # fmt: skip
    deadline = time.time() + PUBLISH_TIMEOUT
    while time.time() < deadline and _publish_statuses(stack, revision) != ["SUCCESS"]:
        time.sleep(1)
    assert _publish_statuses(stack, revision) == ["SUCCESS"]


def _builds(stack: Stack) -> set[str]:
    return {k.split("/")[1] for k in stack.list_blob(BUILDS, f"{PRODUCT}/")}


def _wait_for_the_next_minute(stack: Stack, build_id: str) -> None:
    started = build_id.split("-")[0]
    deadline = time.time() + CLOCK_TIMEOUT
    while time.time() < deadline:
        if stack.exec(RUNNER, "date", "+%Y%m%dT%H%M").stdout.strip() > started:
            return
        time.sleep(2)
    raise AssertionError(f"The runner's clock didn't pass {started}")


def test_an_approved_newer_draft_publishes_a_patch(cleared: Stack):
    """24Q3 published from draft 1; draft 2, from another build, approved: the approvals
    sensor publishes it as 24Q3's next patch, recording the draft, build and approval."""
    stack = cleared

    # draft 1, approved and published as 24Q3
    _execute(stack, "build", "build_request", {"product": PRODUCT})
    [first] = _builds(stack)
    _execute(stack, "promote", "promote_build", {"product": PRODUCT, "build_id": first})
    _approve_and_wait(stack, "1")
    # `in`: a mirror tick that listed before the fixture cleared the store can still report
    # what was there (e.g. 24Q4 from the test above) after the wipe
    assert VERSION in _materialized(stack, "published")

    # draft 2, from a second build (from the first: no plan, load or transform)
    _wait_for_the_next_minute(stack, first)
    _execute(stack, "build", "build_request", {"product": PRODUCT, "from_build": first})
    [second] = _builds(stack) - {first}
    _execute(
        stack, "promote", "promote_build", {"product": PRODUCT, "build_id": second}
    )
    assert f"{VERSION}/2" in _materialized(stack, "drafts")

    # approved: published as the patch, 24Q3 untouched
    _approve_and_wait(stack, "2")
    assert {VERSION, PATCH} <= set(_materialized(stack, "published"))
    patch = _metadata(stack, PUBLISHING, f"{PRODUCT}/{PATCH}/published")
    assert patch["version"] == PATCH
    assert patch["draft_revision_name"] == "2"
    assert patch["build_id"] == second
    assert (patch["approval"]["version"], patch["approval"]["revision"]) == (
        VERSION,
        "2",
    )
    assert patch["approval"]["approver"] == APPROVER
    original = _metadata(stack, PUBLISHING, f"{PRODUCT}/{VERSION}/published")
    assert (original["version"], original["draft_revision_name"]) == (VERSION, "1")
    assert original["build_id"] == first

    # each approval launched publish once: nothing more on later ticks, no second patch
    stack.wait_for_ticks(APPROVALS_SENSOR, n=2)
    assert _publish_statuses(stack, "1") == ["SUCCESS"]
    assert _publish_statuses(stack, "2") == ["SUCCESS"]
    published = {k.split("/")[1] for k in stack.list_blob(PUBLISHING, f"{PRODUCT}/")}
    assert {v for v in published if v.startswith(VERSION)} == {VERSION, PATCH}

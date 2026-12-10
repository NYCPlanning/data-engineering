"""The stack itself: services up, config sound, seed loaded. Module tests (ingest, builds ->
distribute) go in their own files and use the same `stack` fixture."""

from conftest import RUNNER, Stack

DESTINATION_BUCKET = "stack-destination"


def test_dcpy_doctor(stack: Stack):
    # Exits nonzero on any [✗]. No --network: that checks every connector and source host on
    # the internet, and the stack mustn't depend on outside services. Storage reachability is
    # covered by the push tests below.
    out = stack.dcpy("doctor", "--verbose").stdout
    assert "[✓] Setup (dcpy.gde + apps.stack.dcpy_setup:setup)" in out
    assert "[✓] Connectors (29 of 29 build)" in out
    assert (
        "stack.blob: dcpy.connectors.s3.S3Connector from apps.stack.dcpy_setup" in out
    )
    assert (
        "stack.sftp: dcpy.connectors.sftp.SFTPConnector from apps.stack.dcpy_setup"
        in out
    )
    assert (
        "approvals: apps.stack.dcpy_setup.BlobApprovals from apps.stack.dcpy_setup"
        in out
    )
    assert "do.edm.recipes.datasets: dcpy.connectors.ingest_datastore.Connector" in out
    assert "(exempt from DCPY_S3_ENDPOINT_DENYLIST)" in out


def test_generic_cli_sets_up_through_dcpy_setup(stack: Stack):
    # python -m dcpy (what product scripts call) gets DCP's config from DCPY_SETUP
    out = stack.exec(RUNNER, "python", "-m", "dcpy", "doctor").stdout
    assert "[✓] Setup (dcpy.gde via DCPY_SETUP + apps.stack.dcpy_setup:setup)" in out
    assert "[✓] Connectors (29 of 29 build)" in out


DO_RECIPE = """
name: stack_do
version: "1"
product: db-stack
env:
  VERSION_PREV: "0"
inputs:
  missing_versions_strategy: find_freshest
  datasets:
  - name: stack_do_seed
    source: do.edm.recipes.datasets
"""


def test_plan_do_sourced_input(stack: Stack):
    """A recipe input from do.edm.recipes.datasets (in the stack, a stand-in on the gateway at
    edm-recipes/datasets/) resolves its freshest version and file type through that connector,
    by listing: the seed has no latest/ folder."""
    folder = "/tmp/stack_do"
    stack.exec(
        RUNNER,
        "sh",
        "-c",
        f"mkdir -p {folder} && cat > {folder}/recipe.yml",
        input=DO_RECIPE,
    )
    stack.dcpy(
        "lifecycle", "builds", "plan", "recipe",
        "-r", f"{folder}/recipe.yml", "-o", f"{folder}/recipe.lock.yml",
    )  # fmt: skip
    lock = stack.exec(RUNNER, "cat", f"{folder}/recipe.lock.yml").stdout
    assert "source: do.edm.recipes.datasets" in lock
    assert "version: '20250601'" in lock or "version: 20250601" in lock
    assert "latest" not in lock
    assert "file_type: csv" in lock
    assert "archive_date: '2025-06-01'" in lock or "archive_date: 2025-06-01" in lock


def test_definitions_load(stack: Stack):
    stack.dagster("definitions", "validate", "-m", "definitions", "-a", "defs")


def test_daemon_running(stack: Stack):
    rows = stack.sql(
        "dagster",
        "select daemon_type from daemon_heartbeats where timestamp > now() - interval '2 minutes'",
    )
    assert {"SENSOR", "SCHEDULER", "QUEUED_RUN_COORDINATOR"} <= {r[0] for r in rows}


def test_catalog_migrated(stack: Stack):
    rows = stack.sql(
        "de_apps",
        "select table_name from information_schema.tables where table_schema = 'catalog'",
    )
    assert ["versions"] in rows


def test_build_engine_has_postgis(stack: Stack):
    rows = stack.sql(
        "de_build", "select extname from pg_extension where extname = 'postgis'"
    )
    assert rows == [["postgis"]]


def test_seed_loaded(stack: Stack):
    assert (
        stack.read_blob("edm-recipes", "stack/seed_check.csv") == "id,name\n1,stack\n"
    )


def test_ingest_reads_inbox(stack: Stack):
    """An inbox template reads its seeded source file from edm-recipes/inbox/. No --push:
    this only checks the read, not the archive."""
    stack.dcpy(
        "lifecycle", "ingest", "ingest", "bpl_libraries_inbox_test", "-v", "20261201"
    )


def test_destinations(stack: Stack):
    """Placeholder for the distribute tests: clear the destinations, push through the stack's
    connectors, read the files back from storage."""
    prefix = "test_destinations/"
    stack.clear_blob(DESTINATION_BUCKET, prefix)
    stack.clear_sftp()
    assert stack.list_blob(DESTINATION_BUCKET, prefix) == []
    assert stack.list_sftp() == []

    stack.push("stack.blob", f"{prefix}marker.txt", "blob\n")
    stack.push("stack.sftp", "upload/marker.txt", "sftp\n")

    assert stack.list_blob(DESTINATION_BUCKET, prefix) == [f"{prefix}marker.txt"]
    assert stack.read_blob(DESTINATION_BUCKET, f"{prefix}marker.txt") == "blob\n"
    assert stack.list_sftp() == ["upload/marker.txt"]
    assert (
        stack.exec("sftp-server", "cat", "/home/dedev/upload/marker.txt").stdout
        == "sftp\n"
    )

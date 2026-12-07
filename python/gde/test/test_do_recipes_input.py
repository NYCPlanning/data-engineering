"""A recipe input with `source: do.edm.recipes.datasets` resolves against DigitalOcean's
edm-recipes, through that connector, while the default inputs resolve against Azure.

Both resolve to the freshest version by listing: Azure has no `latest/` folder, and
DigitalOcean's (pointing at an older, re-archived version) is ignored."""

import json

import boto3
import pytest
from moto import mock_aws

from dcpy.connectors.ingest_datastore import DatasetType
from dcpy.gde import config as gde_config
from dcpy.lifecycle import connector_registry
from dcpy.lifecycle.builds import plan

AZ_ENDPOINT = "https://az.test"
DO_ENDPOINT = "https://do.test"
AZ_BUCKET = "test-recipes"  # RECIPES_BUCKET, from conftest
DO_BUCKET = "do-recipes"

RECIPE = """
name: Tester
version: 23v1
product: db-test
env:
  VERSION_PREV: 22v1
inputs:
  missing_versions_strategy: find_freshest
  datasets:
  - name: dcp_thing
    source: do.edm.recipes.datasets
    import_as: dcp_thing_do
  - name: dcp_thing
"""


def _client(endpoint: str, key: str):
    return boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=key,
        aws_secret_access_key=f"{key}-secret",
        region_name="us-east-1",
    )


def _archive(client, bucket, folder, version, files, timestamp, *, latest=False):
    config = {
        "id": "dcp_thing",
        "version": version,
        "attributes": {"name": f"{bucket} thing", "url": f"https://{bucket}.example"},
        "transformation": {"run_details": {"timestamp": timestamp}},
    }
    for v in [version, "latest"] if latest else [version]:
        for name in [*files, "config.json"]:
            body = json.dumps(config).encode() if name == "config.json" else b""
            client.put_object(
                Bucket=bucket, Key=f"{folder}/dcp_thing/{v}/{name}", Body=body
            )


@pytest.fixture
def two_stores(monkeypatch):
    monkeypatch.setenv(
        "DCPY_CONFIG", f"{gde_config.CONNECTORS}:{gde_config.DO_CONNECTORS}"
    )
    monkeypatch.setenv("AWS_S3_ENDPOINT", AZ_ENDPOINT)
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "az")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "az-secret")
    monkeypatch.setenv("DO_S3_ENDPOINT", DO_ENDPOINT)
    monkeypatch.setenv("DO_S3_ACCESS_KEY_ID", "do")
    monkeypatch.setenv("DO_S3_SECRET_ACCESS_KEY", "do-secret")
    monkeypatch.setenv("DO_RECIPES_BUCKET", DO_BUCKET)
    # DigitalOcean is denied to everything but its own connector.
    monkeypatch.setenv("DCPY_S3_ENDPOINT_DENYLIST", "do.test")
    monkeypatch.delenv("RECIPES_BUCKET_ROOT_FOLDER", raising=False)
    with mock_aws():
        az, do = _client(AZ_ENDPOINT, "az"), _client(DO_ENDPOINT, "do")
        az.create_bucket(Bucket=AZ_BUCKET)
        do.create_bucket(Bucket=DO_BUCKET)
        # Azure: ingest/datasets/, a parquet. DigitalOcean: datasets/ at the root, a pg_dump.
        _archive(az, AZ_BUCKET, "ingest/datasets", "20261101", ["dcp_thing.parquet"], "2026-11-01T12:00:00+00:00")  # fmt: skip
        _archive(do, DO_BUCKET, "datasets", "20250601", ["dcp_thing.sql", "dcp_thing.csv"], "2025-06-01T12:00:00+00:00")  # fmt: skip
        # An older version re-archived last, with DigitalOcean's latest/ pointing at it.
        _archive(do, DO_BUCKET, "datasets", "20250101", ["dcp_thing.csv"], "2025-07-01T12:00:00+00:00", latest=True)  # fmt: skip
        connector_registry.reload()
        yield
    connector_registry.reload()


@pytest.mark.usefixtures("two_stores")
def test_do_sourced_input_resolves_through_its_connector(tmp_path):
    recipe_path = tmp_path / "recipe.yml"
    recipe_path.write_text(RECIPE)
    planned = plan.plan_recipe(recipe_path)
    by_name = {ds.import_as or ds.id: ds for ds in planned.inputs.datasets}

    do_input = by_name["dcp_thing_do"]
    assert do_input.source == "do.edm.recipes.datasets"
    assert do_input.version == "20250601"
    assert do_input.file_type == DatasetType.pg_dump
    assert do_input.name == f"{DO_BUCKET} thing"
    assert str(do_input.archive_date) == "2025-06-01"
    assert do_input.url == f"https://{DO_BUCKET}.example"

    az_input = by_name["dcp_thing"]
    assert az_input.source == "edm.recipes.datasets"
    assert az_input.version == "20261101"
    assert az_input.file_type == DatasetType.parquet
    assert az_input.url == f"https://{AZ_BUCKET}.example"

    conns = connector_registry.connectors
    assert (
        conns["do.edm.recipes.datasets"].get_latest_version("dcp_thing") == "20250101"
    )
    do_client = conns["do.edm.recipes.datasets"].storage.storage.root_path.client.client
    assert do_client.meta.endpoint_url == DO_ENDPOINT
    az_client = conns["edm.recipes.datasets"].storage.storage.root_path.client.client
    assert az_client.meta.endpoint_url == AZ_ENDPOINT

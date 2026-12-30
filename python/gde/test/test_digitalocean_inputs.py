"""use_digitalocean_inputs(): the stores builds read inputs from (edm.recipes.datasets,
edm.recipes.raw_datasets, edm.private) become DigitalOcean's read-only archives, through
DigitalOcean's own endpoint and keys, while everything else stays on AWS_* (the gateway)."""

import json

import boto3
import pytest
from moto import mock_aws

from dcpy.connectors.ingest_datastore import DatasetType
from dcpy.gde import registrations
from dcpy.lifecycle import connector_registry
from dcpy.lifecycle.builds import plan

AZ_ENDPOINT = "https://az.test"
DO_ENDPOINT = "https://do.test"
DO_RECIPES = "do-recipes"
DO_PRIVATE = "do-private"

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
"""


def _client(endpoint: str, key: str):
    return boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=key,
        aws_secret_access_key=f"{key}-secret",
        region_name="us-east-1",
    )


@pytest.fixture
def do_inputs(monkeypatch):
    monkeypatch.setenv("AWS_S3_ENDPOINT", AZ_ENDPOINT)
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "az")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "az-secret")
    monkeypatch.setenv("DO_S3_ENDPOINT", DO_ENDPOINT)
    monkeypatch.setenv("DO_S3_ACCESS_KEY_ID", "do")
    monkeypatch.setenv("DO_S3_SECRET_ACCESS_KEY", "do-secret")
    monkeypatch.setenv("DO_RECIPES_BUCKET", DO_RECIPES)
    monkeypatch.setenv("DO_PRIVATE_BUCKET", DO_PRIVATE)
    # DigitalOcean is denied to everything but its own connectors.
    monkeypatch.setenv("DCPY_S3_ENDPOINT_DENYLIST", "do.test")
    with mock_aws():
        do = _client(DO_ENDPOINT, "do")
        do.create_bucket(Bucket=DO_RECIPES)
        do.create_bucket(Bucket=DO_PRIVATE)
        config = {
            "id": "dcp_thing",
            "version": "20250601",
            "attributes": {"name": "thing"},
            "transformation": {"run_details": {"timestamp": "2025-06-01T12:00:00"}},
        }
        for name, body in [
            ("dcp_thing.sql", b""),
            ("config.json", json.dumps(config).encode()),
        ]:
            do.put_object(
                Bucket=DO_RECIPES, Key=f"datasets/dcp_thing/20250601/{name}", Body=body
            )
        do.put_object(
            Bucket=DO_RECIPES, Key="raw/dcp_raw/2025-06-01T00:00:00/x.zip", Body=b"z"
        )
        do.put_object(
            Bucket=DO_PRIVATE, Key="datasets/dcp_private/2025/x.csv", Body=b"a,b\n"
        )
        connector_registry.reload()
        registrations.use_digitalocean_inputs(origin="test")
        yield
    connector_registry.reload()


def _endpoint(conn) -> str:
    return conn.storage.storage.root_path.client.client.meta.endpoint_url


@pytest.mark.usefixtures("do_inputs")
def test_default_source_inputs_resolve_on_digitalocean(tmp_path):
    recipe_path = tmp_path / "recipe.yml"
    recipe_path.write_text(RECIPE)
    planned = plan.plan_recipe(recipe_path)
    [ds] = planned.inputs.datasets
    assert ds.source == "edm.recipes.datasets"
    assert ds.version == "20250601"
    assert ds.file_type == DatasetType.pg_dump


@pytest.mark.usefixtures("do_inputs")
def test_input_stores_read_digitalocean(tmp_path):
    conns = connector_registry.connectors
    assert _endpoint(conns["edm.recipes.datasets"]) == DO_ENDPOINT
    raw = conns["edm.recipes.raw_datasets"]
    assert _endpoint(raw) == DO_ENDPOINT
    assert raw.list_versions("dcp_raw") == ["2025-06-01T00:00:00"]
    private = conns["edm.private"]
    private.pull_versioned("dcp_private", "2025", destination_path=tmp_path)
    assert (tmp_path / "x.csv").read_text() == "a,b\n"
    # The stores that aren't inputs stay on the gateway.
    assert _endpoint(conns["edm.publishing.builds"]) == AZ_ENDPOINT


@pytest.mark.usefixtures("do_inputs")
@pytest.mark.parametrize(
    "name", ["edm.recipes.datasets", "edm.recipes.raw_datasets", "edm.private"]
)
def test_input_stores_refuse_writes(name, tmp_path):
    src = tmp_path / "f.txt"
    src.write_text("x")
    conn = connector_registry.connectors[name]
    with pytest.raises(PermissionError, match="read-only"):
        conn.storage.push("dcp_new/1/f.txt", filepath=src)
    with pytest.raises(PermissionError, match="read-only"):
        conn.storage.delete("dcp_thing", overwrite=True)
    if name != "edm.private":
        with pytest.raises(PermissionError, match="read-only"):
            conn.push_versioned("dcp_new", "1", filepath=src, config=None)

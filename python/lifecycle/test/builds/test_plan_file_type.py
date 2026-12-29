"""Planning fails when an unpinned input's freshest version has no file of the type asked for."""

import json
from pathlib import Path

import pytest

from dcpy.connectors.hybrid_pathed_storage import PathedStorageConnector, StorageType
from dcpy.connectors.ingest_datastore import Connector as IngestDatastore
from dcpy.lifecycle import connector_registry
from dcpy.lifecycle.builds import plan

RECIPE = """
name: Tester
version: 23v1
product: db-test
env:
  VERSION_PREV: 22v1
inputs:
  dataset_defaults:
    file_type: parquet
  datasets:
  - name: ds
{pin}"""


def _archive(root: Path, version: str, filename: str) -> None:
    folder = root / "ds" / version
    folder.mkdir(parents=True)
    (folder / "config.json").write_text(
        json.dumps({"id": "ds", "version": version, "attributes": {"name": "ds"}})
    )
    (folder / filename).write_text("data")


@pytest.fixture
def recipes(tmp_path):
    root = tmp_path / "recipes"
    _archive(root, "20140401", "ds.parquet")
    _archive(root, "20180910", "ds.sql")
    connector = IngestDatastore(
        conn_type="edm.recipes.datasets",
        storage=PathedStorageConnector.from_storage_kwargs(
            conn_type="edm.recipes.datasets.local",
            storage_backend=StorageType.LOCAL,
            local_dir=root,
        ),
    )
    connector_registry.connectors.register(connector, conn_type="edm.recipes.datasets")
    yield connector
    connector_registry.reload()


def _plan(tmp_path: Path, pin: str = "") -> plan.Recipe:
    path = tmp_path / "recipe.yml"
    path.write_text(RECIPE.format(pin=pin))
    return plan.plan_recipe(path)


def test_freshest_without_the_file_type_fails(recipes, tmp_path):
    with pytest.raises(FileNotFoundError) as e:
        _plan(tmp_path)
    message = str(e.value)
    assert "ds 20180910 has no parquet file (files: config.json, ds.sql)" in message
    assert "the newest version that has one is 20140401" in message


def test_pinned_version_with_the_file_type_plans(recipes, tmp_path):
    recipe = _plan(tmp_path, "    version: '20140401'\n")
    assert recipe.inputs.datasets[0].version == "20140401"
    assert recipe.inputs.datasets[0].file_type == "parquet"


def test_freshest_with_the_file_type_plans(recipes, tmp_path):
    _archive(tmp_path / "recipes", "20200101", "ds.parquet")
    assert _plan(tmp_path).inputs.datasets[0].version == "20200101"

"""Planning pins the freshest version of an input (highest by version order) in the lock file,
not the most recently archived one, and refuses `latest`."""

import json
from pathlib import Path

import pytest
from pydantic import ValidationError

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
  datasets:
  - name: ds
  - name: ds
    import_as: ds_asked_for_freshest
    version: freshest
  - name: ds
    import_as: ds_pinned
    version: "20260101"
"""


def _archive(root: Path, key: str, version: str, archived_at: str) -> None:
    folder = root / key / version
    folder.mkdir(parents=True)
    config = {
        "id": key,
        "version": version,
        "attributes": {"name": key},
        "transformation": {"run_details": {"timestamp": archived_at}},
    }
    (folder / "config.json").write_text(json.dumps(config))
    (folder / f"{key}.parquet").write_text("data")


@pytest.fixture
def recipes(tmp_path):
    root = tmp_path / "recipes"
    root.mkdir()
    _archive(root, "ds", "20260101", "2026-01-01T09:00:00-05:00")
    _archive(root, "ds", "20260301", "2026-03-01T09:00:00-05:00")
    # An older version re-archived last: latest, but not freshest.
    _archive(root, "ds", "20250601", "2026-04-01T09:00:00-04:00")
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


def _write(tmp_path: Path, text: str) -> Path:
    path = tmp_path / "recipe.yml"
    path.write_text(text)
    return path


def test_lock_file_pins_freshest_not_latest(recipes, tmp_path):
    assert recipes.get_latest_version("ds") == "20250601"

    lock_path = plan.plan(_write(tmp_path, RECIPE), output_path=tmp_path / "lock.yml")
    locked = plan.recipe_from_yaml(lock_path)

    versions = {ds.import_as or ds.id: ds.version for ds in locked.inputs.datasets}
    assert versions == {
        "ds": "20260301",
        "ds_asked_for_freshest": "20260301",
        "ds_pinned": "20260101",
    }
    assert locked.is_resolved


def test_latest_in_a_recipe_is_refused(tmp_path):
    with pytest.raises(ValidationError, match="Use `freshest`"):
        plan.recipe_from_yaml(
            _write(tmp_path, RECIPE.replace("version: freshest", "version: latest"))
        )


@pytest.mark.parametrize(
    "old, new",
    [
        ("find_latest", "find_freshest"),
        ("copy_latest_release", "copy_freshest_release"),
    ],
)
def test_renamed_strategies_say_so(tmp_path, old, new):
    text = RECIPE.replace("inputs:\n", f"inputs:\n  missing_versions_strategy: {old}\n")
    with pytest.raises(ValidationError, match=f"now {new}"):
        plan.recipe_from_yaml(_write(tmp_path, text))


def test_old_unparseable_version_is_skipped(recipes, tmp_path):
    _archive(tmp_path / "recipes", "ds", "test", "2025-01-01T09:00:00-05:00")
    planned = plan.plan_recipe(_write(tmp_path, RECIPE))
    assert planned.inputs.datasets[0].version == "20260301"


def test_newest_unparseable_version_is_skipped_too(recipes, tmp_path):
    _archive(tmp_path / "recipes", "ds", "test", "2026-05-01T09:00:00-04:00")
    planned = plan.plan_recipe(_write(tmp_path, RECIPE))
    assert planned.inputs.datasets[0].version == "20260301"


def test_other_scheme_than_the_newest_archive_is_skipped(recipes, tmp_path):
    # ds moved from dates to 26v1: the dates, though later by calendar year, are skipped.
    _archive(tmp_path / "recipes", "ds", "26v1", "2026-06-01T09:00:00-04:00")
    planned = plan.plan_recipe(_write(tmp_path, RECIPE))
    assert planned.inputs.datasets[0].version == "26v1"

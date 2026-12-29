"""plan_recipe with a VersionIndex: inputs it answers skip the bucket, the rest don't."""

from datetime import date
from unittest import mock

import pytest

from dcpy.connectors import ingest_datastore
from dcpy.connectors.ingest_datastore import DatasetType
from dcpy.lifecycle.builds import plan
from dcpy.lifecycle.builds.version_index import InputRequest, ResolvedInput

RECIPE = """
name: Tester
version: 23v1
product: db-test
env:
  VERSION_PREV: 22v1
inputs:
  missing_versions_strategy: find_freshest
  datasets:
  - name: indexed
  - name: pinned
    version: v1
  - name: unknown
"""

INDEXED = ResolvedInput(
    version="v2",
    file_type=DatasetType.parquet,
    name="indexed name",
    archive_date=date(2026, 11, 1),
    url="https://example.com/indexed",
)


class FakeIndex:
    def __init__(self, answers=None, error=None):
        self.answers = answers or {}
        self.error = error
        self.calls: list = []

    def resolve(self, source, inputs, file_type_preference):
        self.calls.append((source, list(inputs)))
        if self.error:
            raise self.error
        return [self.answers.get(i) for i in inputs]


@pytest.fixture
def recipe_path(tmp_path):
    path = tmp_path / "recipe.yml"
    path.write_text(RECIPE)
    return path


@pytest.fixture
def bucket():
    """The bucket path, faked: records which inputs went to it."""
    connector = mock.Mock(
        spec=ingest_datastore.Connector, conn_type="edm.recipes.datasets"
    )
    connector.list_versions.side_effect = lambda key: ["2024", "2026", "2025"]
    connector.get_name.side_effect = lambda key, version: f"{key} from bucket"
    connector.get_preferred_file_type.return_value = DatasetType.csv
    connector.get_file_types.return_value = {DatasetType.csv}
    connector.get_archive_date.return_value = None
    connector.get_url.return_value = None
    with mock.patch.object(plan, "connectors", {"edm.recipes.datasets": connector}):
        yield connector.get_preferred_file_type


def _by_id(recipe):
    return {ds.id: ds for ds in recipe.inputs.datasets}


def test_index_answers_skip_the_bucket(recipe_path, bucket):
    index = FakeIndex({InputRequest("indexed", "freshest"): INDEXED})
    planned = _by_id(plan.plan_recipe(recipe_path, version_index=index))

    assert index.calls == [
        (
            "edm.recipes.datasets",
            [
                InputRequest("indexed", "freshest"),
                InputRequest("pinned", "v1"),
                InputRequest("unknown", "freshest"),
            ],
        )
    ]
    indexed = planned["indexed"]
    assert (indexed.version, indexed.file_type, indexed.name, indexed.archive_date) == (
        "v2",
        DatasetType.parquet,
        "indexed name",
        date(2026, 11, 1),
    )
    assert planned["pinned"].version == "v1"
    assert planned["unknown"].version == "2026"
    assert {c.args[0] for c in bucket.call_args_list} == {"pinned", "unknown"}


@pytest.mark.parametrize("index", [None, FakeIndex(error=OSError("down"))])
def test_no_index_or_failing_index_reads_the_bucket(recipe_path, bucket, index):
    planned = _by_id(plan.plan_recipe(recipe_path, version_index=index))
    assert planned["indexed"].version == "2026"
    assert planned["indexed"].name == "indexed from bucket"
    assert {c.args[0] for c in bucket.call_args_list} == {
        "indexed",
        "pinned",
        "unknown",
    }


def test_index_is_asked_per_ingest_source(tmp_path):
    """Any ingest datastore's inputs go to the index under that source's name, one batch per
    source; inputs from other connectors are never asked about."""
    path = tmp_path / "recipe.yml"
    path.write_text(
        RECIPE
        + "  - name: elsewhere\n    source: another.datasets\n"
        + "  - name: not_ingest\n    source: some.other.connector\n    version: v9\n"
    )

    def ingest(name):
        c = mock.Mock(spec=ingest_datastore.Connector, conn_type=name)
        c.list_versions.side_effect = lambda key: ["2026"]
        c.get_name.side_effect = lambda key, version: f"{key} from {name}"
        c.get_preferred_file_type.return_value = DatasetType.csv
        c.get_file_types.return_value = {DatasetType.csv}
        c.get_archive_date.return_value = None
        c.get_url.return_value = None
        return c

    other = mock.Mock(conn_type="some.other.connector")
    registry = {
        "edm.recipes.datasets": ingest("edm.recipes.datasets"),
        "another.datasets": ingest("another.datasets"),
        "some.other.connector": other,
    }
    index = FakeIndex({InputRequest("elsewhere", "freshest"): INDEXED})
    with mock.patch.object(plan, "connectors", registry):
        planned = _by_id(plan.plan_recipe(path, version_index=index))

    assert [(source, [i.key for i in inputs]) for source, inputs in index.calls] == [
        ("edm.recipes.datasets", ["indexed", "pinned", "unknown"]),
        ("another.datasets", ["elsewhere"]),
    ]
    assert planned["elsewhere"].name == "indexed name"
    registry["another.datasets"].get_preferred_file_type.assert_not_called()
    assert planned["not_ingest"].version == "v9"

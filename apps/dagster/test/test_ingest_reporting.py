"""apps/dagster/ingest/reporting.py: archived versions as dataset partitions."""

from dagster import DagsterInstance

from ingest import reporting


def test_a_familys_shared_version_is_added_once(monkeypatch):
    """A family's datasets share a partitions definition: a version two of them archived is
    one request, and adding it doesn't collide with itself."""
    family = {"parent": "parent", "child": "parent", "other": "other"}
    monkeypatch.setattr(
        reporting, "partitions_def_name", lambda ds: f"ingest__{family[ds]}"
    )
    archives = [
        reporting.Archive("parent", "20260417"),
        reporting.Archive("child", "20260417"),
        reporting.Archive("other", "1"),
    ]
    with DagsterInstance.ephemeral() as instance:
        instance.add_dynamic_partitions("ingest__other", ["1"])
        requests = reporting.partition_requests(instance, archives)
        assert [(r.partitions_def_name, r.partition_keys) for r in requests] == [
            ("ingest__parent", ["20260417"])
        ]
        reporting.add_partitions(instance, archives)
        assert instance.get_dynamic_partitions("ingest__parent") == ["20260417"]

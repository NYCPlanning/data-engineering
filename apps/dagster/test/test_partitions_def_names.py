"""Partitions definitions are stored by name. Changing one orphans every partition added under
it, so these names are pinned."""

from builds import assets as builds_assets

from ingest import assets as ingest_assets


def test_builds_partitions_def_names():
    assert [
        builds_assets.partitions_def_name("edde", k) for k in builds_assets.KINDS
    ] == ["edde__builds", "edde__drafts", "edde__published"]


def test_ingest_partitions_def_name(monkeypatch):
    class Graph:
        def family(self, dataset):
            return "root"

    monkeypatch.setattr(ingest_assets, "dependency_graph", Graph)
    assert ingest_assets.partitions_def_name("child") == "ingest__root"

"""dataset_versions.archived_since and template_datasets, ingest.groups."""

import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from dcpy.connectors.registry import ConnectorConfigError
from dcpy.lifecycle import dataset_versions
from dcpy.lifecycle.ingest import connectors, groups

from .shared import INGEST_DEF_DIR


def _archive(tmp_path: Path, key: str, version: str) -> None:
    file = tmp_path / f"{key}.parquet"
    file.write_text("x")
    connectors.get_processed_datastore_connector().storage.push(
        f"{key}/{version}/config.json", filepath=file
    )


@pytest.fixture
def no_feeds(monkeypatch):
    monkeypatch.setattr(dataset_versions, "_feed", lambda *_: None)


def test_template_datasets():
    found = dataset_versions.template_datasets(INGEST_DEF_DIR)
    assert found["one_to_many"] == ["test_dataset", "downstream_dataset_2"]
    assert found["simple"] == ["simple"]


@pytest.mark.usefixtures("no_feeds")
class TestListing:
    def test_round_robin(self, tmp_path):
        for key in ["a", "b", "c"]:
            _archive(tmp_path, key, "20260101")
        _archive(tmp_path, "b", "20260201")

        first = dataset_versions.archived_since(["c", "b", "a"], batch_size=2)
        assert first.listed_from == "connector listing"
        assert first.datasets == ["a", "b"]
        assert {k: sorted(v) for k, v in first.archived.items()} == {
            "a": ["20260101"],
            "b": ["20260101", "20260201"],
        }
        second = dataset_versions.archived_since(
            ["a", "b", "c"], first.cursor, batch_size=2
        )
        assert second.datasets == ["c"]
        third = dataset_versions.archived_since(
            ["a", "b", "c"], second.cursor, batch_size=2
        )
        assert third.datasets == ["a", "b"]

    def test_bad_or_stale_cursor_starts_over(self):
        assert dataset_versions.archived_since(["a"], "nonsense").datasets == ["a"]
        stale = json.dumps({"since": None, "next": 7})
        assert dataset_versions.archived_since(["a"], stale).datasets == ["a"]

    def test_unarchived_datasets_are_left_out(self):
        assert dataset_versions.archived_since(["nothing"]).archived == {}


def test_feed_covers_every_dataset_and_moves_the_cursor(monkeypatch):
    seen = datetime(2026, 12, 1, tzinfo=timezone.utc)
    calls = []

    def feed(store, keys, since):
        calls.append((store, list(keys), since))
        return {"a": {"1": None}, "other": {"2": None}}, seen

    monkeypatch.setattr(
        dataset_versions,
        "_feed",
        lambda store, keys, since: (*feed(store, keys, since), "catalog"),
    )
    first = dataset_versions.archived_since(["b", "a"])
    assert (first.listed_from, first.datasets, first.archived) == (
        "catalog",
        ["a", "b"],
        {"a": {"1": None}},
    )
    dataset_versions.archived_since(["a", "b"], first.cursor)
    assert calls == [
        ("edm.recipes.datasets", ["a", "b"], None),
        ("edm.recipes.datasets", ["a", "b"], seen - dataset_versions.FEED_OVERLAP),
    ]


def test_failing_feed_falls_back_to_listing(monkeypatch):
    class _EP:
        name = "broken"

        def load(self):
            def feed(*_):
                raise RuntimeError("down")

            return feed

    monkeypatch.setattr(dataset_versions, "entry_points", lambda group: [_EP()])
    assert dataset_versions.archived_since(["a"]).listed_from == "connector listing"


def test_cursor_keeps_the_newest_time(monkeypatch):
    early = datetime(2026, 1, 1, tzinfo=timezone.utc)
    cursor = json.dumps({"since": (early + timedelta(days=1)).isoformat(), "next": 0})
    monkeypatch.setattr(dataset_versions, "_feed", lambda *_: ({}, early, "catalog"))
    after = dataset_versions.archived_since(["a"], cursor)
    assert json.loads(after.cursor)["since"] == (early + timedelta(days=1)).isoformat()


class TestGroups:
    def test_load(self, tmp_path):
        config = tmp_path / "groups.yml"
        config.write_text(
            "ingest_groups:\n"
            "  weekly:\n"
            "    cron: '7 20 * * 6'\n"
            "    templates: [a, b]\n"
            "  by_hand:\n"
            "    templates: [c]\n"
        )
        found = groups.load_groups([config])
        assert found["weekly"].cron == "7 20 * * 6"
        assert found["weekly"].timezone == "America/New_York"
        assert found["by_hand"].cron is None
        assert [r.template for r in found["weekly"].requests()] == ["a", "b"]
        assert all(r.push and not r.version for r in found["weekly"].requests())

    def test_later_file_replaces_a_group(self, tmp_path):
        one, two = tmp_path / "1.yml", tmp_path / "2.yml"
        one.write_text("ingest_groups:\n  g:\n    templates: [a]\n")
        two.write_text("ingest_groups:\n  g:\n    templates: [b]\n")
        assert groups.load_groups([one, two])["g"].templates == ["b"]

    def test_invalid(self, tmp_path):
        config = tmp_path / "groups.yml"
        config.write_text("ingest_groups:\n  g:\n    templates: []\n")
        with pytest.raises(ConnectorConfigError, match="ingest group 'g'"):
            groups.load_groups([config])

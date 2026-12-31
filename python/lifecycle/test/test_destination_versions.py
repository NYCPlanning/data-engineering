"""destination_versions: an index answers what it can, the rest is listed live, and compare
says whether two stores are on the same version."""

from unittest import mock

import pytest

from dcpy.lifecycle import destination_versions as dv
from dcpy.lifecycle.destination_versions import Comparison, VersionRef


class FakeIndex:
    def __init__(self, answers=None, error=None):
        self.answers = answers or {}
        self.error = error
        self.calls: list = []

    def latest(self, store, refs):
        self.calls.append((store, list(refs)))
        if self.error:
            raise self.error
        return [self.answers.get((store, r)) for r in refs]


class FakeConnector:
    def __init__(self, versions):
        self.versions = versions
        self.asked: list[str] = []

    def get_latest_version(self, key):
        self.asked.append(key)
        v = self.versions[key]
        if isinstance(v, Exception):
            raise v
        return v

    def list_versions(self, key):
        self.asked.append(key)
        v = self.versions[key]
        if isinstance(v, Exception):
            raise v
        return v if isinstance(v, list) else [v]


@pytest.fixture
def stores(monkeypatch):
    found = {
        "bytes": FakeConnector({"pluto.pluto": "25v4", "lion.lion": "25d"}),
        "open_data": FakeConnector(
            {"pluto.pluto.socrata": "25v3", "lion.lion.socrata": KeyError("gone")}
        ),
        "published": FakeConnector({"pluto": "25v4"}),
    }
    monkeypatch.setattr(dv, "connectors", found)
    monkeypatch.setattr(dv, "published_store", lambda: "published")
    return found


def _with(monkeypatch, *indexes):
    monkeypatch.setattr(dv, "_indexes", [(f"i{n}", i) for n, i in enumerate(indexes)])


def test_no_index_lists_live(stores, monkeypatch):
    _with(monkeypatch)
    refs = [VersionRef("pluto", "pluto"), VersionRef("lion", "lion")]
    assert dv.latest_versions("bytes", refs) == {refs[0]: "25v4", refs[1]: "25d"}
    assert stores["bytes"].asked == ["pluto.pluto", "lion.lion"]


def test_index_answers_skip_the_live_listing(stores, monkeypatch):
    pluto, lion = VersionRef("pluto", "pluto"), VersionRef("lion", "lion")
    index = FakeIndex({("bytes", pluto): "25v5"})
    _with(monkeypatch, index)
    assert dv.latest_versions("bytes", [pluto, lion]) == {pluto: "25v5", lion: "25d"}
    assert index.calls == [("bytes", [pluto, lion])]
    assert stores["bytes"].asked == ["lion.lion"]


def test_failing_index_lists_live(stores, monkeypatch):
    _with(monkeypatch, FakeIndex(error=OSError("db down")))
    ref = VersionRef("pluto", "pluto")
    assert dv.latest_versions("bytes", [ref]) == {ref: "25v4"}


def test_not_live_never_lists_the_store(stores, monkeypatch):
    _with(monkeypatch, FakeIndex({("bytes", VersionRef("pluto", "pluto")): "25v5"}))
    pluto, lion = VersionRef("pluto", "pluto"), VersionRef("lion", "lion")
    found = dv.latest_versions("bytes", [pluto, lion], live=False)
    assert found[pluto] == "25v5"
    assert isinstance(found[lion], dv.NotCached)
    assert stores["bytes"].asked == []


def test_index_status_is_the_first_that_reports(monkeypatch):
    class Reports(FakeIndex):
        def status(self):
            return dv.IndexStatus(configured=True)

    _with(monkeypatch, FakeIndex(), Reports())
    assert dv.index_status() == dv.IndexStatus(configured=True)
    _with(monkeypatch, FakeIndex())
    assert dv.index_status() is None


def test_live_failures_come_back_as_exceptions(stores, monkeypatch):
    _with(monkeypatch)
    ref = VersionRef("lion", "lion", "socrata")
    assert isinstance(dv.latest_versions("open_data", [ref])[ref], KeyError)


@pytest.mark.parametrize(
    "source, dest, same",
    [
        ("25v4", "25v4", True),
        ("25v4", "25v3", False),
        ("24q2", "202406", True),  # fuzzy: a quarter and its last month
        ("20240615", "June 2024", True),
        ("", "", False),  # unknown is never the same
        (KeyError("x"), KeyError("x"), False),
        ("25v4", OSError("down"), False),
    ],
)
def test_comparison_same(source, dest, same):
    assert Comparison("bytes", source, "open_data", dest).same is same


def test_compare_reads_each_store_by_its_own_key(stores, monkeypatch):
    _with(monkeypatch)
    c = dv.compare(
        "pluto", "pluto", "bytes", "open_data", dest_destination_id="socrata"
    )
    assert (c.source_version, c.dest_version, c.same) == ("25v4", "25v3", False)
    # published versions are the product's
    c = dv.compare("pluto", "pluto", "published", "bytes")
    assert c.same
    assert stores["published"].asked == ["pluto"]


def test_indexes_come_from_entry_points(monkeypatch):
    ep = mock.Mock()
    ep.name = "catalog"
    ep.load.return_value = "the index"
    broken = mock.Mock()
    broken.name = "broken"
    broken.load.side_effect = ImportError("nope")
    monkeypatch.setattr(dv, "_indexes", None)
    monkeypatch.setattr(dv, "entry_points", lambda group: [broken, ep])
    assert dv.indexes() == [("catalog", "the index")]


def test_published_live_is_the_newest_by_version_order(stores, monkeypatch):
    """Not the highest by name, which puts 26v9 after 26v10."""
    _with(monkeypatch)
    stores["published"].versions["pluto"] = ["26v9", "26v10", "26v10.1", "test"]
    assert dv.newest_published("pluto") == "26v10.1"


def test_newest_published_from_an_index(stores, monkeypatch):
    _with(monkeypatch, FakeIndex({("published", VersionRef("pluto")): "26v2"}))
    assert dv.newest_published("pluto") == "26v2"
    assert stores["published"].asked == []


def test_newest_published_is_none_without_one(stores, monkeypatch):
    _with(monkeypatch)
    stores["published"].versions["colp"] = []
    stores["published"].versions["cscl"] = KeyError("unreadable")
    assert dv.newest_published("colp") is None
    assert dv.newest_published("cscl") is None


@pytest.mark.parametrize(
    ("source", "dest", "newer"),
    [
        ("26v3", "26v2", True),
        ("26v2", "26v3", False),
        ("26v3", "26v3", False),
        ("26v10", "26v9", True),
        ("20261001", "202609", True),  # by month, where they don't parse alike
        ("26v3", "", False),
        ("26v3", KeyError("gone"), False),
        ("26v3", "unparseable", False),
    ],
)
def test_source_newer(source, dest, newer):
    comparison = Comparison(
        source_store="published",
        source_version=source,
        dest_store="open_data",
        dest_version=dest,
    )
    assert comparison.source_newer is newer

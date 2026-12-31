"""The catalog's `destination` and `published` rows: refreshed from fake connectors, read back
through dcpy.lifecycle.destination_versions. The database is an in-memory table with
db.record_listings' semantics (the real SQL is covered by apps/dcpy_integration_tests)."""

from datetime import datetime
from types import SimpleNamespace
from unittest import mock

import pytest

from dcpy.lifecycle import destination_versions as lifecycle_dv
from dcpy.lifecycle import events
from dcpy.lifecycle.destination_versions import VersionRef
from dcpy.lifecycle.distribute.live import Live
from dcpy.services.catalog import db, lifecycle_events
from dcpy.services.catalog import destination_versions as dv

PUBLISHED_STORE = "test.published"


class SingleVersion:
    """Open Data: one live version, what the description says."""

    def __init__(self, live: dict[str, str]):
        self.live = live
        self.asked: list[str] = []

    def list_versions(self, key):
        self.asked.append(key)
        return [self.live[key]]

    def get_latest_version(self, key):
        self.asked.append(key)
        return self.live[key]


class MultiVersion:
    """Bytes, published: every version, newest first by string, which isn't version order."""

    def __init__(self, listed: dict[str, list[str]]):
        self.listed = listed
        self.asked: list[str] = []

    def list_versions(self, key):
        self.asked.append(key)
        v = self.listed[key]
        if isinstance(v, Exception):
            raise v
        return sorted(v, reverse=True)

    def get_latest_version(self, key):
        return self.list_versions(key)[0]

    def get_page_url(self, key):
        return f"https://bytes/{key}"


class StatedLatest(MultiVersion):
    """Bytes: every version, and the page's own "Latest Release" (None: the page doesn't say)."""

    def __init__(self, listed, stated):
        super().__init__(listed)
        self.stated = stated

    def stated_latest_version(self, key):
        return self.stated.get(key)


def _dest(id, type, four_four=None):
    return SimpleNamespace(
        id=id, type=type, custom={"four_four": four_four} if four_four else {}
    )


def _metadata():
    datasets = {
        "pluto": {
            "pluto": [
                _dest("socrata", "open_data", "abcd-1234"),
                _dest("bytes", "bytes"),
                _dest("s3", "storage"),
            ],
            "mappluto": [_dest("socrata", "open_data", "efgh-5678")],
        },
        "lion": {"lion": [_dest("bytes", "bytes")]},
    }

    def product(name):
        return SimpleNamespace(
            get_datasets_by_id=lambda: {
                ds: SimpleNamespace(id=ds, destinations=dests)
                for ds, dests in datasets[name].items()
            }
        )

    return SimpleNamespace(
        metadata=SimpleNamespace(products=list(datasets)), product=product
    )


class FakeTable:
    """catalog.versions as a dict, with record_listings' and query's semantics."""

    def __init__(self):
        self.rows: dict[tuple, db.VersionRow] = {}

    def record_listings(self, rows, latest, **_):
        for r in rows:
            self.rows[(r.domain, r.store, r.key, r.version)] = r
        for (d, s, k), version in latest.items():
            for (rd, rs, rk, rv), r in self.rows.items():
                if (rd, rs, rk) == (d, s, k):
                    r.is_latest = rv == version
        return db.WriteCounts(added=len(rows))

    def query(self, domain, *, store=None, latest_only=False, products=None, **_):
        domains = {domain} if isinstance(domain, str) else set(domain)
        return [
            r
            for r in self.rows.values()
            if r.domain in domains
            and (store is None or r.store == store)
            and (not latest_only or r.is_latest)
            and (products is None or r.details.get("product") in products)
        ]

    def latest(self, store, key):
        return [r.version for r in self.rows.values() if r.key == key and r.is_latest]

    def versions(self, store, key):
        return sorted(r.version for r in self.rows.values() if r.key == key)


@pytest.fixture
def table(monkeypatch):
    t = FakeTable()
    monkeypatch.setattr(db, "record_listings", t.record_listings)
    monkeypatch.setattr(db, "query", t.query)
    monkeypatch.setattr(db, "is_configured", lambda: True)
    return t


@pytest.fixture
def stores(monkeypatch):
    found = {
        "open_data": SingleVersion(
            {"pluto.pluto.socrata": "25v3", "pluto.mappluto.socrata": "25v3"}
        ),
        "bytes": MultiVersion(
            {"pluto.pluto.bytes": ["25v1", "25v2", "25v10"], "lion.lion.bytes": ["25d"]}
        ),
        PUBLISHED_STORE: MultiVersion({"pluto": ["25v9", "25v10"], "lion": []}),
    }
    for module in (dv, lifecycle_dv):
        monkeypatch.setattr(module, "connectors", found)
        monkeypatch.setattr(module, "published_store", lambda: PUBLISHED_STORE)
    monkeypatch.setattr(dv.product_metadata, "load", lambda **_: _metadata())
    # pluto declares major_minor: 25v10 is newer than 25v2
    monkeypatch.setattr(
        dv.product_versions,
        "declared_scheme",
        lambda p: "major_minor" if p == "pluto" else None,
    )
    monkeypatch.setattr(
        lifecycle_dv, "_indexes", [("catalog", dv.CatalogDestinationIndex())]
    )
    return found


def test_destinations_skip_storage():
    keys = {(d.store, d.key, d.uid) for d in dv.destinations(_metadata())}
    assert keys == {
        ("open_data", "pluto.pluto.socrata", "abcd-1234"),
        ("bytes", "pluto.pluto.bytes", None),
        ("open_data", "pluto.mappluto.socrata", "efgh-5678"),
        ("bytes", "lion.lion.bytes", None),
    }


def test_multi_version_latest_is_by_scheme(table, stores):
    dv.refresh()
    assert table.versions("bytes", "pluto.pluto.bytes") == ["25v1", "25v10", "25v2"]
    assert table.latest("bytes", "pluto.pluto.bytes") == ["25v10"]
    assert table.latest(PUBLISHED_STORE, "pluto") == ["25v10"]
    row = table.rows[("destination", "bytes", "pluto.pluto.bytes", "25v10")]
    assert row.details == {
        "product": "pluto",
        "dataset": "pluto",
        "destination_id": "bytes",
        "uid": None,
        "url": "https://bytes/pluto.pluto.bytes",
    }


def test_single_version_keeps_history(table, stores):
    dv.refresh()
    stores["open_data"].live["pluto.pluto.socrata"] = "25v4"
    dv.refresh()
    assert table.versions("open_data", "pluto.pluto.socrata") == ["25v3", "25v4"]
    assert table.latest("open_data", "pluto.pluto.socrata") == ["25v4"]


def test_empty_listing_clears_latest_failed_one_leaves_it(table, stores):
    dv.refresh()
    stores["open_data"].live["pluto.pluto.socrata"] = (
        ""  # no version in the description
    )
    stores["bytes"].listed["pluto.pluto.bytes"] = OSError("bytes down")
    results = dv.refresh()
    assert table.latest("open_data", "pluto.pluto.socrata") == []
    assert table.latest("bytes", "pluto.pluto.bytes") == ["25v10"]
    assert results["destination"].errors == [
        "bytes pluto.pluto.bytes: OSError: bytes down"
    ]


def test_each_failed_listing_is_logged(table, stores, caplog):
    stores["bytes"].listed["pluto.pluto.bytes"] = OSError("bytes down")
    with caplog.at_level("WARNING", logger="dcpy"):
        dv.refresh()
    assert any(
        "bytes pluto.pluto.bytes: OSError: bytes down" in r.getMessage()
        for r in caplog.records
    )


def test_catalog_only_read_never_lists_live(table, stores):
    dv.refresh()
    for s in stores.values():
        s.asked.clear()
    cached = VersionRef("pluto", "pluto", "socrata")
    missing = VersionRef("pluto", "notindexed", "socrata")
    found = lifecycle_dv.latest_versions("open_data", [cached, missing], live=False)
    assert found[cached] == "25v3"
    assert isinstance(found[missing], lifecycle_dv.NotCached)
    assert stores["open_data"].asked == []


def test_status_reports_configuration_and_refresh_time(monkeypatch):
    when = datetime(2026, 12, 30, 7, 0)
    monkeypatch.setattr(db, "is_configured", lambda: True)
    monkeypatch.setattr(db, "last_refreshed", lambda domains, conn_url=None: when)
    assert dv.CatalogDestinationIndex().status() == lifecycle_dv.IndexStatus(True, when)
    monkeypatch.setattr(db, "is_configured", lambda: False)
    assert dv.CatalogDestinationIndex().status() == lifecycle_dv.IndexStatus(False)


def test_undecidable_scheme_has_no_latest():
    with mock.patch.object(dv.product_versions, "declared_scheme", lambda p: None):
        assert dv.pick_latest("x", ["25v1", "20250101"]) is None
        assert dv.pick_latest("x", ["anything"]) == "anything"
        assert dv.pick_latest("x", []) is None


def test_lifecycle_reads_the_catalog_and_lists_the_rest_live(table, stores):
    dv.refresh()
    for s in stores.values():
        s.asked.clear()
    refs = [
        VersionRef("pluto", "pluto", "socrata"),
        VersionRef("pluto", "mappluto", "socrata"),
        VersionRef("pluto", "notindexed", "socrata"),
    ]
    stores["open_data"].live["pluto.notindexed.socrata"] = "24v1"
    found = lifecycle_dv.latest_versions("open_data", refs)
    assert [found[r] for r in refs] == ["25v3", "25v3", "24v1"]
    assert stores["open_data"].asked == ["pluto.notindexed.socrata"]

    # Bytes by product.dataset, any destination; published versions apply to every dataset
    c = lifecycle_dv.compare(
        "pluto", "pluto", "bytes", "open_data", dest_destination_id="socrata"
    )
    assert (c.source_version, c.dest_version, c.same) == ("25v10", "25v3", False)
    assert lifecycle_dv.compare("pluto", "pluto", PUBLISHED_STORE, "bytes").same
    assert stores["bytes"].asked == stores[PUBLISHED_STORE].asked == []


def test_unreachable_catalog_lists_live(table, stores, monkeypatch):
    dv.refresh()
    monkeypatch.setattr(db, "query", mock.Mock(side_effect=OSError("db down")))
    ref = VersionRef("pluto", "pluto", "socrata")
    assert lifecycle_dv.latest_versions("open_data", [ref]) == {ref: "25v3"}
    assert stores["open_data"].asked[-1] == "pluto.pluto.socrata"


def test_unconfigured_catalog_answers_nothing(monkeypatch):
    monkeypatch.setattr(db, "is_configured", lambda: False)
    monkeypatch.setattr(db, "query", mock.Mock(side_effect=AssertionError))
    assert dv.CatalogDestinationIndex().latest("bytes", [VersionRef("p")]) == [None]


def test_disagreeing_destinations_dont_answer():
    rows = [
        db.VersionRow(
            domain="destination",
            store="open_data",
            key=f"p.d.{dest}",
            version=v,
            is_latest=True,
            details={"product": "p", "dataset": "d", "destination_id": dest},
        )
        for dest, v in [("a", "1"), ("b", "2")]
    ]
    assert dv.latest_from_rows(
        rows, [VersionRef("p", "d"), VersionRef("p", "d", "b")]
    ) == [None, "2"]


def test_distributed_event_rereads_the_destination(table, stores):
    dv.refresh()
    stores["open_data"].live["pluto.pluto.socrata"] = "25v4"
    stores["open_data"].asked.clear()
    lifecycle_events.handle(
        events.DatasetDistributed(
            store="open_data",
            product="pluto",
            dataset="pluto",
            destination_id="socrata",
            version="25v4",
            published=True,
        )
    )
    assert stores["open_data"].asked == ["pluto.pluto.socrata"]
    assert table.latest("open_data", "pluto.pluto.socrata") == ["25v4"]
    row = table.rows[("destination", "open_data", "pluto.pluto.socrata", "25v4")]
    assert row.details["uid"] == "abcd-1234"


def test_distributed_event_ignored_when_unconfigured(table, stores, monkeypatch):
    monkeypatch.setattr(db, "is_configured", lambda: False)
    lifecycle_events.handle(
        events.DatasetDistributed("open_data", "pluto", "pluto", "socrata", "1", True)
    )
    assert table.rows == {}


@pytest.mark.parametrize(
    "stated, latest",
    [
        ("25v2", "25v2"),  # the page wins over the scheme's newest (25v10)
        (None, "25v10"),  # the page doesn't say: by scheme
        ("26v1", "25v10"),  # not a listed version: by scheme
    ],
)
def test_stated_latest_wins_over_scheme(table, stores, stated, latest):
    stores["bytes"] = StatedLatest(
        {"pluto.pluto.bytes": ["25v1", "25v2", "25v10"], "lion.lion.bytes": ["25d"]},
        {"pluto.pluto.bytes": stated},
    )
    dv.refresh()
    assert table.versions("bytes", "pluto.pluto.bytes") == ["25v1", "25v10", "25v2"]
    assert table.latest("bytes", "pluto.pluto.bytes") == [latest]


def test_version_published_event_relists_the_product(table, stores):
    dv.refresh()
    stores[PUBLISHED_STORE].listed["pluto"].append("26v1")
    stores[PUBLISHED_STORE].asked.clear()
    lifecycle_events.handle(
        events.VersionPublished(store=PUBLISHED_STORE, product="pluto", version="26v1")
    )
    assert stores[PUBLISHED_STORE].asked == ["pluto"]
    assert table.latest(PUBLISHED_STORE, "pluto") == ["26v1"]


def test_live_reads_back_what_was_recorded(table, stores):
    dv.refresh()
    stores["open_data"].live["pluto.pluto.socrata"] = "25v4"
    stores["open_data"].live["pluto.mappluto.socrata"] = ""  # no version stated
    dv.refresh()
    found = dv.live(
        "open_data",
        ["pluto.pluto.socrata", "pluto.mappluto.socrata", "lion.lion.socrata"],
    )
    assert found == {
        "pluto.pluto.socrata": Live("25v4"),
        "pluto.mappluto.socrata": Live(None),
    }
    assert dv.live("open_data", []) == {}


def test_live_raises_when_the_catalog_does(monkeypatch):
    monkeypatch.setattr(db, "query", mock.Mock(side_effect=OSError("db down")))
    with pytest.raises(OSError):
        dv.live("open_data", ["pluto.pluto.socrata"])

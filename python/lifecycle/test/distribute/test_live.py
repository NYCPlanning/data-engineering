"""Comparing what's live on a destination with its newest receipt: picking the receipt from the
published store (moto), and the comparison's outcomes."""

from datetime import datetime, timedelta, timezone

import pytest

from dcpy.lifecycle import connector_registry
from dcpy.lifecycle.distribute import live
from dcpy.lifecycle.stores import packages
from dcpy.lifecycle.stores.connectors import PublishedConnector

PUSHED_AT = datetime(2026, 12, 16, 15, 30, 12, tzinfo=timezone.utc)


@pytest.fixture
def published(create_buckets):
    connector_registry.connectors.register(
        PublishedConnector.create(), conn_type="edm.publishing.published"
    )
    yield
    connector_registry.connectors.clear()


def _receipt(**kwargs) -> packages.Receipt:
    return packages.Receipt(
        **{
            "product": "colp",
            "version": "24c",
            "dataset": "colp",
            "destination_id": "socrata",
            "destination_type": "open_data",
            "pushed_at": PUSHED_AT,
            "package": "colp/24c/packages/colp",
            "files": [],
            "publish": True,
            "metadata_only": False,
            **kwargs,
        }
    )


def _at(minutes: int) -> datetime:
    return PUSHED_AT + timedelta(minutes=minutes)


def test_newest_receipt_across_versions(published):
    packages.write_receipt(_receipt())
    packages.write_receipt(_receipt(version="25a", pushed_at=_at(10)))
    # an older push of a later version doesn't make it newest
    packages.write_receipt(_receipt(version="25b", pushed_at=_at(-60)))
    packages.write_receipt(_receipt(destination_id="bytes", destination_type="bytes"))

    found = live.newest_receipts("colp")
    assert found[("colp", "socrata")].version == "25a"
    assert found[("colp", "bytes")].version == "24c"

    only = live.newest_receipts("colp", [("colp", "socrata")])
    assert set(only) == {("colp", "socrata")}
    assert live.newest_receipts("nothing") == {}


def test_unpublished_open_data_push_doesnt_count(published):
    packages.write_receipt(_receipt())
    # a revision left open on Open Data: nothing changed live
    packages.write_receipt(_receipt(version="25a", pushed_at=_at(10), publish=False))
    assert live.newest_receipts("colp")[("colp", "socrata")].version == "24c"


def test_only_unpublished_pushes_is_no_receipt(published):
    packages.write_receipt(_receipt(publish=False))
    assert live.newest_receipts("colp") == {}


def test_other_types_count_unpublished_pushes():
    assert live.counts_as_live(_receipt(destination_type="bytes", publish=False))
    assert not live.counts_as_live(_receipt(publish=False))
    assert live.is_live_checked("open_data")
    assert not live.is_live_checked("bytes")


URL = "https://data.cityofnewyork.us/d/abcd-1234"


@pytest.mark.parametrize(
    ("receipt", "live_now", "outcome", "passed"),
    [
        (_receipt(), live.Live("24c", URL), live.Outcome.MATCH, True),
        # the same date version, written differently
        (_receipt(version="20240301"), live.Live("24Q1"), live.Outcome.MATCH, True),
        (_receipt(), live.Live("25a", URL), live.Outcome.MISMATCH, False),
        (None, live.Live("25a"), live.Outcome.NO_RECEIPT, True),
        (None, live.LiveUnknown("no catalog"), live.Outcome.NO_RECEIPT, True),
        (_receipt(), live.LiveUnknown("no catalog"), live.Outcome.UNKNOWN, True),
        (_receipt(), live.Live(None, URL), live.Outcome.UNKNOWN, True),
    ],
)
def test_compare(receipt, live_now, outcome, passed):
    check = live.compare(receipt, live_now)
    assert check.outcome == outcome
    assert check.passed == passed
    assert check.receipt == receipt
    assert check.note


def test_mismatch_says_both_versions():
    check = live.compare(_receipt(), live.Live("25a", URL))
    assert "25a" in check.note and "24c" in check.note
    assert check.live == live.Live("25a", URL)


def test_recent_receipts_newest_first_and_limited(published):
    from dcpy.lifecycle.distribute import receipt_log

    packages.write_receipt(_receipt())
    packages.write_receipt(_receipt(version="25a", pushed_at=_at(10)))
    packages.write_receipt(_receipt(destination_id="bytes", pushed_at=_at(-5)))

    found = receipt_log.recent_receipts(["colp"])
    assert [(r.version, r.destination_id) for r in found] == [
        ("25a", "socrata"),
        ("24c", "socrata"),
        ("24c", "bytes"),
    ]
    assert [r.version for r in receipt_log.recent_receipts(["colp"], limit=1)] == [
        "25a"
    ]
    assert receipt_log.recent_receipts(["nothing"]) == []

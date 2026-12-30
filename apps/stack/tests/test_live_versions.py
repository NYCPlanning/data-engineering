"""The `live_version` checks on Open Data destination assets, per apps/dagster/SPEC.md
(Distribution > Distribute): `destination_live_versions` (daily, after the catalog's nightly
refresh) compares the version the catalog records live on each Open Data destination with the
newest receipt that published there.

Seeded here, nothing pushed: a receipt of colp at VERSION on its `socrata` destination, written
through dcpy into the products bucket, and the catalog's `destination` row for it. Nothing
reaches Socrata."""

import json

import pytest
from conftest import Stack

JOB = "destination_live_versions"
SCHEDULE = "destination_live_versions_daily"
PRODUCT, DATASET, DESTINATION = "colp", "colp", "socrata"
KEY = f"{PRODUCT}.{DATASET}.{DESTINATION}"
ASSET_KEY = json.dumps([PRODUCT, f"{DATASET}.{DESTINATION}"])
VERSION = "99z"  # no real colp version
PUBLISHING = "products"

_WRITE_RECEIPT = """
import sys
from datetime import datetime, timezone
import dcpy.gde
from dcpy.lifecycle.stores import packages
dcpy.gde.setup()
product, dataset, destination, version = sys.argv[1:5]
print(packages.write_receipt(packages.Receipt(
    product=product, version=version, dataset=dataset, destination_id=destination,
    destination_type="open_data", pushed_at=datetime.now(timezone.utc),
    package=packages.package_key(product, version, dataset), files=[], publish=True,
    metadata_only=False,
)))
"""


def _record_live(stack: Stack, version: str) -> None:
    details = json.dumps(
        {"product": PRODUCT, "dataset": DATASET, "destination_id": DESTINATION}
    )
    stack.sql(
        "de_apps",
        f"delete from catalog.versions where domain = 'destination' and key = '{KEY}'",
    )
    stack.sql(
        "de_apps",
        "insert into catalog.versions (domain, store, key, version, is_latest, details) "
        f"values ('destination', 'open_data', '{KEY}', '{version}', true, '{details}')",
    )


def _evaluation(stack: Stack, run_id: str) -> tuple[str, str]:
    """(execution status, evaluation event) of colp.socrata's check in the run."""
    rows = stack.sql(
        "dagster",
        "select execution_status, evaluation_event from asset_check_executions "
        f"where run_id = '{run_id}' and asset_key = '{ASSET_KEY}' "
        "and check_name = 'live_version'",
    )
    assert len(rows) == 1, rows
    return rows[0][0], rows[0][1]


@pytest.fixture
def receipt(stack: Stack):
    key = stack.python(_WRITE_RECEIPT, PRODUCT, DATASET, DESTINATION, VERSION).strip()
    yield key
    stack.clear_blob(PUBLISHING, f"{PRODUCT}/{VERSION}/")
    stack.sql(
        "de_apps",
        f"delete from catalog.versions where domain = 'destination' and key = '{KEY}'",
    )


def test_live_version_checks(stack: Stack, receipt: str):
    tick = stack.schedule_tick(SCHEDULE)
    assert tick["default_status"] == "RUNNING"
    assert len(tick["requests"]) == 1

    # Live is what we pushed: passes.
    _record_live(stack, VERSION)
    status, event = _evaluation(stack, stack.execute_job(JOB))
    assert status == "SUCCEEDED"
    assert '"match"' in event

    # Another version published by hand: warns, with both versions.
    _record_live(stack, "98a")
    status, event = _evaluation(stack, stack.execute_job(JOB))
    assert status == "FAILED"
    assert '"mismatch"' in event and "98a" in event and VERSION in event

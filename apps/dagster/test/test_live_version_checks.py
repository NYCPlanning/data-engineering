"""The live_version checks on Open Data destination assets: which destinations get one, the
job running them with a fake catalog and fake receipts, and what each outcome reports."""

from datetime import datetime, timezone
from unittest import mock

import pytest
from builds import assets, checks
from dagster import (
    AssetCheckKey,
    AssetCheckSeverity,
    DagsterEventType,
    Definitions,
    DynamicPartitionsDefinition,
)

from dcpy.lifecycle.distribute import live
from dcpy.lifecycle.stores import packages
from dcpy.services import catalog
from dcpy.services.catalog import destination_versions as dv

PRODUCT = "template"
SOCRATA = assets.Destination(PRODUCT, "template", "socrata", "open_data")
OTHER = assets.Destination(PRODUCT, "boroughs", "socrata", "open_data")
SFTP = assets.Destination(PRODUCT, "template", "stack_sftp", "storage")
FOUND = [SOCRATA, OTHER, SFTP]
URL = "https://data.cityofnewyork.us/d/abcd-1234"
PUSHED_AT = datetime(2026, 12, 16, 15, 30, tzinfo=timezone.utc)


def _receipt(version: str, dataset: str = "template") -> packages.Receipt:
    return packages.Receipt(
        product=PRODUCT,
        version=version,
        dataset=dataset,
        destination_id="socrata",
        destination_type="open_data",
        pushed_at=PUSHED_AT,
        package=f"template/{version}/packages/{dataset}",
        files=[],
        publish=True,
        metadata_only=False,
    )


def _defs() -> Definitions:
    return Definitions.merge(
        Definitions(assets=assets.distribution_specs(FOUND)),
        checks.live_version_definitions(FOUND),
    )


def _run(defs: Definitions, keys: set[AssetCheckKey] | None = None) -> dict:
    """{asset check key: its evaluation} from running the checks' job (or some checks)."""
    job = defs.resolve_job_def("destination_live_versions")
    if keys is not None:
        job = job.get_subset(asset_check_selection=keys)
    result = job.execute_in_process()
    evaluations = [
        e.event_specific_data
        for e in result.all_events
        if e.event_type == DagsterEventType.ASSET_CHECK_EVALUATION
    ]
    return {
        AssetCheckKey(e.asset_key, e.check_name): e
        for e in evaluations  # type: ignore
    }


@pytest.fixture
def receipts(monkeypatch):
    found = {("template", "socrata"): _receipt("24Q3")}
    newest = mock.Mock(return_value=found)
    monkeypatch.setattr(live, "newest_receipts", newest)
    return newest


@pytest.fixture
def recorded(monkeypatch):
    monkeypatch.setattr(catalog, "is_configured", lambda: True)
    found = {
        "template.template.socrata": live.Live("24Q3", URL),
        "template.boroughs.socrata": live.Live("24Q2", URL),
    }
    reader = mock.Mock(return_value=found)
    monkeypatch.setattr(dv, "live", reader)
    return found


def test_only_open_data_destinations_get_a_check():
    defs = _defs()
    keys = set(defs.resolve_asset_graph().asset_check_keys)
    assert keys == {checks.check_key(SOCRATA), checks.check_key(OTHER)}
    assert {s.name for s in defs.schedules} == {"destination_live_versions_daily"}
    # the destination assets keep their partitions; the check isn't partitioned
    spec = next(
        s
        for s in assets.distribution_specs(FOUND)
        if s.key == checks.check_key(SOCRATA).asset_key
    )
    assert isinstance(spec.partitions_def, DynamicPartitionsDefinition)


def test_no_checked_destinations_no_definitions():
    assert checks.make_live_version_checks([SFTP]) is None
    defs = checks.live_version_definitions([SFTP])
    assert not list(defs.jobs or []) and not list(defs.schedules or [])


def test_match_passes_mismatch_warns_no_receipt_passes(receipts, recorded):
    found = _run(_defs())
    match = found[checks.check_key(SOCRATA)]
    assert match.passed
    assert match.metadata["outcome"].value == "match"
    assert match.metadata["receipt_version"].value == "24Q3"
    assert match.metadata["destination_url"].value == URL

    # boroughs: nothing pushed yet
    no_receipt = found[checks.check_key(OTHER)]
    assert no_receipt.passed
    assert no_receipt.metadata["outcome"].value == "no_receipt"

    # someone published 24Q2 by hand
    recorded["template.template.socrata"] = live.Live("24Q2", URL)
    mismatch = _run(_defs())[checks.check_key(SOCRATA)]
    assert not mismatch.passed
    assert mismatch.severity == AssetCheckSeverity.WARN
    md = {k: v.value for k, v in mismatch.metadata.items()}
    assert md["outcome"] == "mismatch"
    assert md["live_version"] == "24Q2"
    assert md["receipt_version"] == "24Q3"
    assert md["receipt_pushed_at"] == PUSHED_AT.isoformat()
    assert md["destination_id"] == "socrata"
    assert md["destination_url"] == URL


def test_one_check_on_demand(receipts, recorded):
    found = _run(_defs(), {checks.check_key(SOCRATA)})
    assert set(found) == {checks.check_key(SOCRATA)}
    receipts.assert_called_once_with(PRODUCT, [("template", "socrata")])


def test_unconfigured_catalog_is_unknown(receipts, monkeypatch):
    monkeypatch.setattr(catalog, "is_configured", lambda: False)
    monkeypatch.setattr(dv, "live", mock.Mock(side_effect=AssertionError))
    check = _run(_defs())[checks.check_key(SOCRATA)]
    assert check.passed
    assert check.metadata["outcome"].value == "unknown"
    assert check.metadata["live_version"].value == "unknown"
    assert catalog.CATALOG_PG_URL_ENV_VAR in check.description


def test_unreachable_catalog_is_unknown(receipts, monkeypatch):
    monkeypatch.setattr(catalog, "is_configured", lambda: True)
    monkeypatch.setattr(dv, "live", mock.Mock(side_effect=OSError("db down")))
    check = _run(_defs())[checks.check_key(SOCRATA)]
    assert check.passed
    assert check.metadata["outcome"].value == "unknown"
    assert "db down" in check.description


def test_unrecorded_destination_is_unknown(receipts, recorded):
    del recorded["template.template.socrata"]
    check = _run(_defs())[checks.check_key(SOCRATA)]
    assert check.passed
    assert check.metadata["outcome"].value == "unknown"


def test_unreadable_receipts_are_unknown(recorded, monkeypatch):
    monkeypatch.setattr(
        live, "newest_receipts", mock.Mock(side_effect=OSError("store down"))
    )
    check = _run(_defs())[checks.check_key(SOCRATA)]
    assert check.passed
    assert check.metadata["outcome"].value == "unknown"
    assert "store down" in check.description

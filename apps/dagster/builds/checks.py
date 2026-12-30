"""`live_version`: an asset check on each destination asset whose destination states its live
version (dcpy.lifecycle.distribute.live.LIVE_CHECKED; today Open Data). The destination assets
keep every version ever pushed (receipts are history); this check says whether the one live is the
one we last pushed.

It compares the version the version catalog last recorded live on the destination (its
`destination` rows: `destination_versions`, refreshed nightly at 2am and after each push) with
the newest receipt of the dataset and destination that changed what's live (on Open Data, one
that published):

- pass: the same version.
- fail, warn severity: another version is live. Someone edited or published outside our pushes,
  or a push half-failed.
- pass, with a note: no receipt yet; or the live version is unknown (the catalog is unset or
  unreachable, hasn't recorded the destination, or the destination states no version).

`destination_live_versions` runs every check; `destination_live_versions_daily` runs it after
the nightly refresh. A check can also be run on its own from the asset.
"""

from collections.abc import Iterable, Iterator

from dagster import (
    AssetCheckExecutionContext,
    AssetCheckKey,
    AssetCheckResult,
    AssetChecksDefinition,
    AssetCheckSeverity,
    AssetCheckSpec,
    AssetSelection,
    DefaultScheduleStatus,
    Definitions,
    MetadataValue,
    ScheduleDefinition,
    define_asset_job,
    multi_asset_check,
)
from dcpy.lifecycle.distribute import live

from .assets import Destination, destination_key

CHECK_NAME = "live_version"


def destination_ref(d: Destination) -> str:
    """The destination's key in the catalog and its connector: product.dataset.destination."""
    return f"{d.product}.{d.dataset}.{d.destination}"


def check_key(d: Destination) -> AssetCheckKey:
    return AssetCheckKey(
        destination_key(d.product, d.dataset, d.destination), CHECK_NAME
    )


def checked(found: Iterable[Destination]) -> list[Destination]:
    return [d for d in found if live.is_live_checked(d.type)]


def live_versions(
    dests: list[Destination],
) -> dict[Destination, live.Live | live.LiveUnknown]:
    """What the catalog last recorded live on each destination, or why that's unknown."""
    from dcpy.services import catalog
    from dcpy.services.catalog import destination_versions as dv

    if not catalog.is_configured():
        unknown = live.LiveUnknown(
            f"The version catalog isn't configured ({catalog.CATALOG_PG_URL_ENV_VAR})."
        )
        return {d: unknown for d in dests}
    found: dict[Destination, live.Live | live.LiveUnknown] = {}
    for store in sorted({d.type for d in dests}):
        of_store = [d for d in dests if d.type == store]
        try:
            recorded = dv.live(store, [destination_ref(d) for d in of_store])
        except Exception as e:
            unknown = live.LiveUnknown(f"The version catalog is unreachable: {e}")
            found.update({d: unknown for d in of_store})
            continue
        for d in of_store:
            found[d] = recorded.get(destination_ref(d)) or live.LiveUnknown(
                "The version catalog hasn't recorded this destination "
                "(destination_versions)."
            )
    return found


def run_checks(dests: list[Destination]) -> dict[Destination, live.LiveCheck]:
    found = live_versions(dests)
    checks: dict[Destination, live.LiveCheck] = {}
    for product in sorted({d.product for d in dests}):
        of_product = [d for d in dests if d.product == product]
        try:
            receipts = live.newest_receipts(
                product, [(d.dataset, d.destination) for d in of_product]
            )
        except Exception as e:
            for d in of_product:
                checks[d] = live.LiveCheck(
                    live.Outcome.UNKNOWN, f"Can't read {product}'s receipts: {e}"
                )
            continue
        for d in of_product:
            checks[d] = live.compare(receipts.get((d.dataset, d.destination)), found[d])
    return checks


def check_result(d: Destination, check: live.LiveCheck) -> AssetCheckResult:
    metadata: dict = {
        "outcome": check.outcome.value,
        "destination_id": d.destination,
        "destination_type": d.type,
    }
    if check.live:
        metadata["live_version"] = check.live.version or ""
        if check.live.url:
            metadata["destination_url"] = MetadataValue.url(check.live.url)
        if check.live.as_of:
            metadata["live_as_of"] = check.live.as_of.isoformat()
    else:
        metadata["live_version"] = "unknown"
    if check.receipt:
        metadata["receipt_version"] = check.receipt.version
        metadata["receipt_pushed_at"] = check.receipt.pushed_at.isoformat()
    return AssetCheckResult(
        asset_key=destination_key(d.product, d.dataset, d.destination),
        check_name=CHECK_NAME,
        passed=check.passed,
        severity=AssetCheckSeverity.WARN,
        description=check.note,
        metadata=metadata,
    )


def make_live_version_checks(
    found: Iterable[Destination],
) -> AssetChecksDefinition | None:
    """One check per destination that states its live version; None when there are none."""
    dests = checked(found)
    if not dests:
        return None
    by_key = {check_key(d): d for d in dests}

    @multi_asset_check(
        name="check_live_versions",
        specs=[
            AssetCheckSpec(
                CHECK_NAME,
                asset=destination_key(d.product, d.dataset, d.destination),
                description=f"Whether the version live on {d.destination} ({d.type}) is "
                "the one last pushed there, by its receipts.",
            )
            for d in dests
        ],
        can_subset=True,
    )
    def check_live_versions(
        context: AssetCheckExecutionContext,
    ) -> Iterator[AssetCheckResult]:
        selected = [by_key[k] for k in context.selected_asset_check_keys]
        for d, check in run_checks(selected).items():
            context.log.info(f"{destination_ref(d)}: {check.outcome}: {check.note}")
            yield check_result(d, check)

    return check_live_versions


def live_version_definitions(found: Iterable[Destination]) -> Definitions:
    """The checks, the job running them all and its daily schedule; nothing without checks."""
    checks = make_live_version_checks(found)
    if checks is None:
        return Definitions()
    job = define_asset_job(
        name="destination_live_versions",
        selection=AssetSelection.checks(checks),
        description="Check that each destination's live version is the one last pushed.",
    )
    schedule = ScheduleDefinition(
        name="destination_live_versions_daily",
        job=job,
        # after destination_versions_nightly (2am) has refreshed what's live
        cron_schedule="0 4 * * *",
        execution_timezone="America/New_York",
        default_status=DefaultScheduleStatus.RUNNING,
    )
    return Definitions(asset_checks=[checks], jobs=[job], schedules=[schedule])

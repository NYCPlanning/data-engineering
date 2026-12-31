"""Sensors on the publishing stores and on approvals.

- `builds_mirror`: builds, drafts, published versions, packages (a published version's
  `package/{dataset}/` folders and the packages made from BYTES;
  dcpy.lifecycle.stores.packages) and distribution receipts
  written outside Dagster (GitHub Actions, the dcpy CLI, a bulk copy) become partitions and
  materializations of the product assets, a receipt of its destination's asset. dcpy lists a
  batch of products per tick, round-robin (dcpy.lifecycle.builds.artifacts.listing.listed_since). What has no asset
  (e.g. a receipt for a destination no longer in product metadata) is left out.
- `approved_drafts`: when dcpy reports a draft as approved (dcpy.lifecycle.approvals), launch
  `publish` for it. dcpy decides what it publishes as (approvals.to_publish): its version when
  that isn't published; the version's next patch when the draft is newer than the ones the
  version and its patches were published from; otherwise nothing (that draft, or a newer one,
  is published). "Published" is the `<product>/published` partitions. The run key is the
  draft, so each approval launches publish at most once. An approval of a version with a
  publish run in flight waits for it, one launch per version per tick.
- `inbox_uploads`: for products made elsewhere, whose recipe's input is their upload
  (dcpy.lifecycle.builds.handed_over), launch `build` for each version uploaded, e.g.
  `inbox/<product>/<version>/`, once the upload has settled (no file newer than
  DAGSTER_INBOX_SETTLE_SECONDS) and unless the version is published. The build is then promoted,
  reviewed and published like any other. The run key is the upload and its newest file's time,
  so an upload whose build failed launches again once it's replaced.
- `auto_distribute`: when a `publish` run (packages built in the build, published with the
  version; or a `build` run that published with no review) or a `package_datasets` run (packages made from BYTES) finishes, launch `distribute`
  for each package it reported, to that dataset's destinations without `auto: false`. It reads
  those runs, not the assets, so packages the mirror reports (a backfill, a copy) are never
  pushed. The run key is (product, version, dataset), so each package launches distribute
  once; re-pushes are launched by hand. Stopped by default (DAGSTER_AUTO_DISTRIBUTE turns it
  on; the stack sets it): turning it on is the switch for pushing to Open Data from here. Its
  pushes publish Socrata's revision (`publish`).

No sensor watches what's live on a destination: the `live_version` asset checks (checks.py)
compare it with the receipts, on a schedule.
"""

import os
from datetime import datetime, timezone

from dagster import (
    AssetKey,
    DagsterEventType,
    DagsterRunStatus,
    DefaultSensorStatus,
    RunRequest,
    RunsFilter,
    SensorEvaluationContext,
    SensorResult,
    SkipReason,
    sensor,
)
from dagster_utils import auto_distribute_on, sensor_interval_seconds

from . import assets, reporting
from .jobs import (
    FIRST_OPS,
    build_job,
    distribute_job,
    package_job,
    publish_job,
    run_config,
)

MIRROR_SENSOR = "builds_mirror"
APPROVALS_SENSOR = "approved_drafts"
INBOX_SENSOR = "inbox_uploads"
AUTO_DISTRIBUTE_SENSOR = "auto_distribute"
# An upload is built once its newest file is this old, so a run doesn't start halfway
# through one. The stack sets a few seconds.
INBOX_SETTLE_ENV_VAR = "DAGSTER_INBOX_SETTLE_SECONDS"
DEFAULT_INBOX_SETTLE_SECONDS = 600
SOURCE = "mirror"
MIRROR_BATCH = 10
# Listing stops after this long: a tick must finish within Dagster's sensor timeout (60 s by
# default), and the gateway can take several seconds per product.
MIRROR_BUDGET_SECONDS = 25


def make_mirror_sensor(product_names: list[str], distribution_keys: set[AssetKey]):
    """`distribution_keys`: the package and destination assets defined."""
    defined = distribution_keys | {
        assets.asset_key(p, kind) for p in product_names for kind in assets.KINDS
    }

    @sensor(
        name=MIRROR_SENSOR,
        minimum_interval_seconds=sensor_interval_seconds(),
        default_status=DefaultSensorStatus.RUNNING,
        description="Reports builds, drafts, published versions, packages and distribution "
        "receipts as "
        "partitions of the product assets, for those Dagster didn't write.",
    )
    def builds_mirror(context: SensorEvaluationContext) -> SensorResult:
        from dcpy.lifecycle.builds.artifacts import listing

        found = listing.listed_since(
            product_names, context.cursor, MIRROR_BATCH, MIRROR_BUDGET_SECONDS
        )
        listed = [
            p
            for artifacts in found.listed
            for p in reporting.listed(artifacts)
            if p.asset in defined
        ]
        new, skipped = reporting.unreported(context.instance, listed)
        if skipped:
            context.log.warning(
                f"Skipped {len(skipped)} key(s) that can't be partition keys: "
                f"{', '.join(f'{p.asset.to_user_string()} {p.key}' for p in skipped)}"
            )
        context.log.info(
            f"{', '.join(a.product for a in found.listed)}: {len(listed)} listed, "
            f"{len(new)} new"
        )
        return SensorResult(
            cursor=found.cursor,
            dynamic_partitions_requests=reporting.partition_requests(
                context.instance, reporting.keys_by_def(new)
            ),
            asset_events=[reporting.materialization(p, source=SOURCE) for p in new],
        )

    return builds_mirror


def publish_run_key(product: str, version: str, revision: str) -> str:
    return f"publish:{product}/{version}/{revision}"


# Publish runs not finished: an approval of a version with one waits for it.
_IN_FLIGHT = [
    DagsterRunStatus.QUEUED,
    DagsterRunStatus.NOT_STARTED,
    DagsterRunStatus.STARTING,
    DagsterRunStatus.STARTED,
]
RUN_KEY_TAG = "dagster/run_key"


def _launched_publish_keys(instance) -> set[str]:
    """The run keys of every publish run launched with one: this sensor's."""
    return {
        value
        for _, values in instance.get_run_tags([RUN_KEY_TAG], value_prefix="publish:")
        for value in values
    }


def _publishing(instance) -> set[tuple[str, str]]:
    """(product, version) of each publish run not finished, however it was launched."""
    op_name, _ = FIRST_OPS["publish"]
    found = set()
    for record in instance.get_run_records(
        RunsFilter(job_name=publish_job.name, statuses=_IN_FLIGHT)
    ):
        ops = (record.dagster_run.run_config or {}).get("ops", {})
        request = ops.get(op_name, {}).get("config", {}).get("request", {})
        found.add((request.get("product"), request.get("version")))
    return found


def make_approvals_sensor(product_names: list[str]):
    known = set(product_names)
    # (product, version) -> the draft a published version came from. Published versions are
    # immutable, so each is read once per process.
    came_from: dict[tuple[str, str], object] = {}

    @sensor(
        name=APPROVALS_SENSOR,
        job=publish_job,
        minimum_interval_seconds=sensor_interval_seconds(),
        default_status=DefaultSensorStatus.RUNNING,
        description="Launches publish for each draft dcpy reports as approved, once: as its "
        "version, or as the version's next patch when that's published from an older draft.",
    )
    def approved_drafts(context: SensorEvaluationContext):
        from dcpy.connectors.registry import ConnectorConfigError
        from dcpy.lifecycle import approvals
        from dcpy.lifecycle.launch import PublishRequest

        try:
            source = approvals.source()
        except ConnectorConfigError as e:
            return SkipReason(
                f"No approvals connector ({approvals.source_name()}): {e}"
            )
        found = [a for a in source.approvals() if a.product in known and a.revision]
        launched = _launched_publish_keys(context.instance)
        # One publish of a version at a time: what an approval publishes as depends on what
        # the one before published.
        busy = _publishing(context.instance)
        published: dict[str, list[str]] = {}
        requests = []
        for a in sorted(found, key=lambda a: a.time):
            run_key = publish_run_key(a.product, a.version, a.revision)
            if run_key in launched or (a.product, a.version) in busy:
                continue
            if a.product not in published:
                published[a.product] = list(
                    context.instance.get_materialized_partitions(
                        assets.asset_key(a.product, assets.PUBLISHED)
                    )
                )

            def _from(version: str, product: str = a.product):
                if (product, version) not in came_from:
                    came_from[(product, version)] = approvals.published_from(
                        product, version
                    )
                return came_from[(product, version)]

            try:
                target = approvals.to_publish(
                    a,
                    published[a.product],
                    published_from=_from,
                    draft_build_id=lambda a=a: approvals.draft_build_id(
                        a.product, a.version, a.revision
                    ),
                )
            except Exception as e:
                context.log.warning(f"{a.product} {a.draft}: can't tell ({e!r})")
                continue
            if target.version is None:
                context.log.debug(f"{a.product} {a.draft}: skipped, {target.reason}")
                continue
            context.log.info(
                f"{a.product} {a.draft}: publishing as {target.version}, {target.reason}"
            )
            busy.add((a.product, a.version))
            request = PublishRequest(
                product=a.product,
                version=a.version,
                draft_revision_num=a.revision_num,
                is_patch=target.is_patch,
            )
            requests.append(
                RunRequest(
                    run_key=run_key,
                    run_config=run_config("publish", request),
                    tags={
                        "product": a.product,
                        "version": a.version,
                        "publish_as": target.version,
                        "approver": a.approver,
                        "approval_link": a.link or "",
                    },
                )
            )
        if not requests:
            return SkipReason(f"{len(found)} approval(s), none to publish")
        return requests

    return approved_drafts


def upload_run_key(product: str, version: str, uploaded: datetime) -> str:
    return f"upload:{product}/{version}/{uploaded.isoformat()}"


def _settle_seconds() -> int:
    return int(os.environ.get(INBOX_SETTLE_ENV_VAR) or DEFAULT_INBOX_SETTLE_SECONDS)


def make_inbox_sensor():
    @sensor(
        name=INBOX_SENSOR,
        job=build_job,
        minimum_interval_seconds=sensor_interval_seconds(),
        default_status=DefaultSensorStatus.RUNNING,
        description="Launches a build of each version uploaded of a product made elsewhere "
        "(its recipe's input is its upload), once.",
    )
    def inbox_uploads(context: SensorEvaluationContext):
        from dcpy.lifecycle.builds import handed_over
        from dcpy.lifecycle.launch import BuildRequest

        found = handed_over.uploads()
        if not found:
            return SkipReason("Nothing uploaded")
        now = datetime.now(timezone.utc)
        published: dict[str, set[str]] = {}
        requests, settling = [], 0
        for u in found:
            if u.product not in published:
                published[u.product] = set(
                    context.instance.get_materialized_partitions(
                        assets.asset_key(u.product, assets.PUBLISHED)
                    )
                )
            if u.version in published[u.product]:
                continue
            if (now - u.time).total_seconds() < _settle_seconds():
                settling += 1
                continue
            request = BuildRequest(product=u.product, version=u.version)
            requests.append(
                RunRequest(
                    run_key=upload_run_key(u.product, u.version, u.time),
                    run_config=run_config("build", request),
                    tags={"product": u.product, "upload": u.location},
                )
            )
        if not requests:
            return SkipReason(
                f"{len(found)} upload(s), none to build ({settling} settling)"
            )
        return requests

    return inbox_uploads


# The jobs whose runs report packages: publish (packages built in the build, published with
# the version), build (the same, for a build published with no review) and package_datasets
# (packages made from BYTES).
PACKAGING_JOBS = (publish_job.name, build_job.name, package_job.name)


def distribute_run_key(product: str, version: str, dataset: str) -> str:
    return f"distribute:{product}/{version}/{dataset}"


_FINISHED = [
    DagsterRunStatus.SUCCESS,
    DagsterRunStatus.FAILURE,
    DagsterRunStatus.CANCELED,
]


def packaged_by_run(instance, run_id: str) -> list[tuple[str, str, str]]:
    """(product, version, dataset) of each package a run reported."""
    found = []
    for entry in instance.all_logs(
        run_id, of_type=DagsterEventType.ASSET_MATERIALIZATION
    ):
        m = entry.asset_materialization
        packaged = m and m.partition and assets.packaged_dataset(m.asset_key)
        if packaged:
            product, dataset = packaged
            found.append((product, m.partition, dataset))
    return found


def make_auto_distribute_sensor(product_names: list[str]):
    known = set(product_names)

    @sensor(
        name=AUTO_DISTRIBUTE_SENSOR,
        job=distribute_job,
        minimum_interval_seconds=sensor_interval_seconds(),
        default_status=DefaultSensorStatus.RUNNING
        if auto_distribute_on()
        else DefaultSensorStatus.STOPPED,
        description="Launches distribute for each package a publish or package_datasets run "
        "reports, to its dataset's destinations without `auto: false`, once.",
    )
    def auto_distribute(context: SensorEvaluationContext):
        from dcpy.lifecycle import product_metadata
        from dcpy.lifecycle.launch import DistributeRequest

        # The cursor is the last packaging run seen (publish or package_datasets), by when it
        # finished. The first tick starts from the latest one, so turning the sensor on
        # pushes nothing packaged before.
        if context.cursor is None:
            latest = [
                r.update_timestamp.timestamp()
                for job in PACKAGING_JOBS
                for r in context.instance.get_run_records(
                    RunsFilter(job_name=job, statuses=_FINISHED),
                    limit=1,
                    order_by="update_timestamp",
                )
            ]
            context.update_cursor(str(max(latest, default=0.0)))
            return SkipReason(
                "Started: distributing packages from runs finished from now on"
            )

        after = datetime.fromtimestamp(float(context.cursor), tz=timezone.utc)
        records = sorted(
            (
                r
                for job in PACKAGING_JOBS
                for r in context.instance.get_run_records(
                    RunsFilter(job_name=job, statuses=_FINISHED, updated_after=after),
                    order_by="update_timestamp",
                    ascending=True,
                )
            ),
            key=lambda r: r.update_timestamp,
        )
        if not records:
            return SkipReason("No publish or package runs finished")
        context.update_cursor(str(records[-1].update_timestamp.timestamp()))

        org_md = None
        requests = []
        # A package reported twice (e.g. published, then a package run) launches once.
        seen: set[str] = set()
        for record in records:
            run_id = record.dagster_run.run_id
            for product, version, dataset in packaged_by_run(context.instance, run_id):
                run_key = distribute_run_key(product, version, dataset)
                if product not in known or run_key in seen:
                    continue
                seen.add(run_key)
                org_md = org_md or product_metadata.load()
                paths = org_md.query_auto_destinations(
                    product_ids={product}, dataset_ids={dataset}
                )
                if not paths:
                    context.log.info(f"{product}.{dataset}: no automatic destinations")
                    continue
                request = DistributeRequest(
                    product=product,
                    version=version,
                    datasets=[dataset],
                    destination_ids=[p.split(".")[2] for p in paths],
                    # An automatic push publishes Socrata's revision. Later this belongs in
                    # per-destination config: not every destination has revisions.
                    publish=True,
                )
                requests.append(
                    RunRequest(
                        run_key=run_key,
                        run_config=run_config("distribute", request),
                        tags={"product": product, "package_run": run_id},
                    )
                )
        if not requests:
            return SkipReason(
                f"{len(records)} publish or package run(s), nothing to distribute"
            )
        return requests

    return auto_distribute

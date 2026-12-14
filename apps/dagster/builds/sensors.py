"""Sensors on the publishing stores and on approvals.

- `builds_mirror`: builds, drafts and published versions written outside Dagster (GitHub
  Actions, the dcpy CLI, a bulk copy) become partitions and materializations of the product
  assets. dcpy lists a batch of products per tick, round-robin
  (dcpy.lifecycle.builds.artifacts.listing.listed_since).
- `approved_drafts`: when dcpy reports a draft as approved (dcpy.lifecycle.approvals), launch
  `publish` for it. The run key is the draft, so each approval launches publish once. Drafts
  whose version is already published are skipped: a patch is a new version.
"""

from dagster import (
    DefaultSensorStatus,
    RunRequest,
    SensorEvaluationContext,
    SensorResult,
    SkipReason,
    sensor,
)
from dagster_utils import sensor_interval_seconds

from . import assets, reporting
from .jobs import publish_job, run_config

MIRROR_SENSOR = "builds_mirror"
APPROVALS_SENSOR = "approved_drafts"
SOURCE = "mirror"
MIRROR_BATCH = 10
# Listing stops after this long: a tick must finish within Dagster's sensor timeout (60 s by
# default), and the gateway can take several seconds per product.
MIRROR_BUDGET_SECONDS = 25


def make_mirror_sensor(product_names: list[str]):
    @sensor(
        name=MIRROR_SENSOR,
        minimum_interval_seconds=sensor_interval_seconds(),
        default_status=DefaultSensorStatus.RUNNING,
        description="Reports builds, drafts and published versions as partitions of the "
        "product assets, for those Dagster didn't write.",
    )
    def builds_mirror(context: SensorEvaluationContext) -> SensorResult:
        from dcpy.lifecycle.builds.artifacts import listing

        found = listing.listed_since(
            product_names, context.cursor, MIRROR_BATCH, MIRROR_BUDGET_SECONDS
        )
        listed = [p for artifacts in found.listed for p in reporting.listed(artifacts)]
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


def make_approvals_sensor(product_names: list[str]):
    known = set(product_names)

    @sensor(
        name=APPROVALS_SENSOR,
        job=publish_job,
        minimum_interval_seconds=sensor_interval_seconds(),
        default_status=DefaultSensorStatus.RUNNING,
        description="Launches publish for each draft dcpy reports as approved, once.",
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
        found = [a for a in source.approvals() if a.product in known]
        published: dict[str, set[str]] = {}
        requests = []
        for a in sorted(found, key=lambda a: a.time):
            if a.product not in published:
                published[a.product] = set(
                    context.instance.get_materialized_partitions(
                        assets.asset_key(a.product, assets.PUBLISHED)
                    )
                )
            if a.version in published[a.product]:
                continue
            request = PublishRequest(
                product=a.product,
                version=a.version,
                draft_revision_num=a.revision_num,
            )
            requests.append(
                RunRequest(
                    run_key=publish_run_key(a.product, a.version, a.revision),
                    run_config=run_config("publish", request),
                    tags={
                        "product": a.product,
                        "approver": a.approver,
                        "approval_link": a.link or "",
                    },
                )
            )
        if not requests:
            return SkipReason(f"{len(found)} approval(s), none to publish")
        return requests

    return approved_drafts

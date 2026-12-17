"""Sensors on the publishing stores and on approvals.

- `builds_mirror`: builds, drafts and published versions written outside Dagster (GitHub
  Actions, the dcpy CLI, a bulk copy) become partitions and materializations of the product
  assets. dcpy lists a batch of products per tick, round-robin
  (dcpy.lifecycle.builds.artifacts.listing.listed_since).
- `approved_drafts`: when dcpy reports a draft as approved (dcpy.lifecycle.approvals), launch
  `publish` for it. The run key is the draft, so each approval launches publish once. Drafts
  whose version is already published are skipped: a patch is a new version.
- `inbox_uploads`: for products we don't build (dcpy.lifecycle.builds.collect), launch
  `collect` for each version uploaded to the inbox, `published/<product>/<version>/`, once the
  upload has settled (no file newer than DAGSTER_INBOX_SETTLE_SECONDS) and unless the version is
  published. The upload is the approval. The run key is the upload and its newest file's time,
  so an upload that failed to collect launches again once it's replaced.
"""

import os
from datetime import datetime, timezone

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
from .jobs import collect_job, publish_job, run_config

MIRROR_SENSOR = "builds_mirror"
APPROVALS_SENSOR = "approved_drafts"
INBOX_SENSOR = "inbox_uploads"
# An upload is collected once its newest file is this old, so a run doesn't start halfway
# through one. The stack sets a few seconds.
INBOX_SETTLE_ENV_VAR = "DAGSTER_INBOX_SETTLE_SECONDS"
DEFAULT_INBOX_SETTLE_SECONDS = 600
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


def collect_run_key(product: str, version: str, uploaded: datetime) -> str:
    return f"collect:{product}/{version}/{uploaded.isoformat()}"


def _settle_seconds() -> int:
    return int(os.environ.get(INBOX_SETTLE_ENV_VAR) or DEFAULT_INBOX_SETTLE_SECONDS)


def make_inbox_sensor(product_names: list[str]):
    @sensor(
        name=INBOX_SENSOR,
        job=collect_job,
        minimum_interval_seconds=sensor_interval_seconds(),
        default_status=DefaultSensorStatus.RUNNING,
        description="Launches collect for each version of a product we don't build uploaded "
        "to the inbox (published/<product>/<version>/), once.",
    )
    def inbox_uploads(context: SensorEvaluationContext):
        from dcpy.lifecycle.builds import collect
        from dcpy.lifecycle.launch import CollectRequest

        if not product_names:
            return SkipReason("No products we don't build")
        found = collect.uploads(product_names)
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
            request = CollectRequest(product=u.product, version=u.version)
            requests.append(
                RunRequest(
                    run_key=collect_run_key(u.product, u.version, u.time),
                    run_config=run_config("collect", request),
                    tags={"product": u.product, "upload": u.location},
                )
            )
        if not requests:
            return SkipReason(
                f"{len(found)} upload(s), none to collect ({settling} settling)"
            )
        return requests

    return inbox_uploads

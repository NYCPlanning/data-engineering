"""One schedule per ingest group with a cron (`ingest_groups:` in DCPY_CONFIG), each launching an
`ingest` run per template. dcpy exits early for a version that's already archived, so a run per
template per tick is cheap. Stopped by default: they start at the ingest cutover."""

from dagster import (
    DefaultScheduleStatus,
    RunRequest,
    ScheduleDefinition,
    ScheduleEvaluationContext,
)
from dcpy.lifecycle.ingest.groups import IngestGroup

from .job import ingest_job, run_config


def make_schedule(group: IngestGroup) -> ScheduleDefinition:
    assert group.cron, f"ingest group {group.name} has no cron"

    def requests(context: ScheduleEvaluationContext):
        for request in group.requests():
            yield RunRequest(
                run_config=run_config(request),
                tags={"ingest_group": group.name, "template": request.template},
            )

    return ScheduleDefinition(
        name=f"ingest_{group.name}",
        cron_schedule=group.cron,
        execution_timezone=group.timezone,
        job=ingest_job,
        execution_fn=requests,
        default_status=DefaultScheduleStatus.STOPPED,
        description=f"Ingest {len(group.templates)} template(s) of group {group.name}.",
    )


def make_schedules(groups: dict[str, IngestGroup]) -> list[ScheduleDefinition]:
    return [make_schedule(g) for _, g in sorted(groups.items()) if g.cron]

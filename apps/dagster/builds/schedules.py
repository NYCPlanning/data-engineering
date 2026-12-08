"""`published_grid_daily`: adds each product's grid (its versions from the first published one
through today's, plus its cadence's `ahead`) as partitions of `<product>/published`, so a
missing version shows. Only adds."""

from dagster import DefaultScheduleStatus, ScheduleDefinition

from .jobs import published_grid_job

published_grid_daily = ScheduleDefinition(
    name="published_grid_daily",
    job=published_grid_job,
    cron_schedule="0 5 * * *",
    execution_timezone="America/New_York",
    default_status=DefaultScheduleStatus.RUNNING,
    tags={"product": "all"},
)

"""`postgres_schemas`: the Postgres build engine's databases and schemas, kept in sync daily by
dcpy.gde.postgres_schemas.sync. Missing build databases are created and stale schemas dropped;
`dry_run` only logs what it would do."""

from datetime import timedelta

from dagster import (
    AssetExecutionContext,
    DefaultScheduleStatus,
    Failure,
    Field,
    MaterializeResult,
    Noneable,
    ScheduleDefinition,
    asset,
    define_asset_job,
)


@asset(
    name="postgres_schemas",
    group_name="builds",
    description=(
        "The build engine's databases and schemas: missing build databases created, stale "
        "schemas dropped (dcpy.gde.postgres_schemas)."
    ),
    config_schema={
        "dry_run": Field(bool, default_value=False, description="Only log changes"),
        "grace_days": Field(
            int,
            default_value=7,
            description="Keep builds' schemas younger than this, uploaded or not",
        ),
        "keep_days": Field(
            Noneable(int),
            default_value=None,
            description=(
                "Drop a build's schema this many days after its build started, unless it "
                "backs an open draft. Unset: DCPY_BUILD_SCHEMA_KEEP_DAYS, or 14"
            ),
        ),
    },
)
def postgres_schemas(context: AssetExecutionContext) -> MaterializeResult:
    from dcpy.gde import postgres_schemas as gde_postgres_schemas

    config = context.op_config
    keep_days = config["keep_days"]
    result = gde_postgres_schemas.sync(
        dry_run=config["dry_run"],
        grace=timedelta(days=config["grace_days"]),
        keep=timedelta(days=keep_days) if keep_days is not None else None,
    )
    created, dropped = (
        ("Would create", "Would drop") if result.dry_run else ("Created", "Dropped")
    )
    for database in result.created:
        context.log.info(f"{created} {database}")
    for database, drops in result.dropped.items():
        for drop in drops:
            context.log.info(f"{dropped} {database}.{drop.schema}: {drop.reason}")
    if result.failed:
        raise Failure(f"Couldn't drop: {result.failed}")
    return MaterializeResult(
        metadata={
            "dry_run": result.dry_run,
            "created": result.created,
            "dropped": {
                db: [d.schema for d in drops] for db, drops in result.dropped.items()
            },
        }
    )


sync_postgres_schemas = define_asset_job(
    name="sync_postgres_schemas", selection=[postgres_schemas]
)

postgres_schemas_daily = ScheduleDefinition(
    name="postgres_schemas_daily",
    job=sync_postgres_schemas,
    cron_schedule="41 20 * * *",
    execution_timezone="America/New_York",
    default_status=DefaultScheduleStatus.RUNNING,
)

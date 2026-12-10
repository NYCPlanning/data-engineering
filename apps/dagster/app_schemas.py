"""Our apps' Postgres schemas (dcpy.services.migrations sets, e.g. `catalog`), migrated by Dagster.

- `app_db_schemas`: one partition per migration set. Materializing one upgrades that set to
  head; metadata records the revision before and after.
- `app_db_schemas_pending` (running by default): each tick, compares every set's revision with
  its head and launches `app_db_schemas` for the sets behind. That's how a deploy's new
  revisions get applied, with no manual step. A set whose URL isn't set, whose database can't be
  reached, or whose last upgrade to the same head failed is skipped, with the reason in the tick.
- `downgrade_app_schema`: rolls a set back to a revision. Manual only, on no schedule or sensor.
  Stop `app_db_schemas_pending` first, or its next tick upgrades the set again.

See apps/docker/README.md (Database migrations).
"""

from dagster import (
    AssetExecutionContext,
    Config,
    DagsterRunStatus,
    DefaultSensorStatus,
    Failure,
    MaterializeResult,
    OpExecutionContext,
    RunRequest,
    RunsFilter,
    SensorEvaluationContext,
    SensorResult,
    SkipReason,
    StaticPartitionsDefinition,
    asset,
    define_asset_job,
    job,
    op,
    sensor,
)
from dagster_utils import sensor_interval_seconds
from dcpy.services import migrations

ASSET = "app_db_schemas"
SENSOR = "app_db_schemas_pending"
SET_TAG = "app_db_schemas/set"
FROM_TAG = "app_db_schemas/from"
TO_TAG = "app_db_schemas/to"

PARTITIONS = StaticPartitionsDefinition(sorted(migrations.discover()))


def _rev(revision: str | None) -> str:
    return revision or "base"


def require_at_head(set_name: str) -> None:
    """Fail clearly when a set's schema isn't at its head, rather than migrate from a job that
    reads or writes it."""
    ms = migrations.get(set_name)
    at, head = migrations.current(ms), migrations.head(ms)
    if at != head:
        raise Failure(
            f"The {ms.schema} schema is at {_rev(at)}, its head is {head}: run {ASSET} "
            f"(partition {set_name}) first. The {SENSOR} sensor launches it on its own."
        )


@asset(
    name=ASSET,
    group_name="app_db",
    partitions_def=PARTITIONS,
    description=(
        "Our apps' Postgres schemas, one partition per migration set "
        "(dcpy.services.migrations). Materializing a partition upgrades it to head."
    ),
)
def app_db_schemas(context: AssetExecutionContext) -> MaterializeResult:
    ms = migrations.get(context.partition_key)
    if not ms.url():
        raise Failure(f"{ms.url_env_var} isn't set on the runner")
    before = migrations.current(ms)
    migrations.upgrade(ms)
    after = migrations.current(ms)
    context.log.info(f"{ms.name}: {_rev(before)} -> {_rev(after)}")
    return MaterializeResult(
        metadata={
            "schema": ms.schema,
            "before": _rev(before),
            "after": _rev(after),
            "head": _rev(migrations.head(ms)),
        }
    )


app_db_schemas_job = define_asset_job("app_db_schemas_job", selection=[ASSET])


def pending(instance, sets: dict[str, migrations.MigrationSet]):
    """(run requests, skip reasons) for the sets whose schema is behind its head."""
    requests, reasons = [], []
    for name, ms in sorted(sets.items()):
        if not ms.url():
            reasons.append(f"{name}: {ms.url_env_var} not set")
            continue
        try:
            at, head = migrations.current(ms), migrations.head(ms)
        except Exception as e:
            reasons.append(f"{name}: can't read its revision ({type(e).__name__}: {e})")
            continue
        if at == head:
            continue
        tags = {SET_TAG: name, FROM_TAG: _rev(at), TO_TAG: _rev(head)}
        last = next(
            iter(instance.get_runs(filters=RunsFilter(tags={SET_TAG: name}), limit=1)),
            None,
        )
        if last is not None and not last.is_finished:
            reasons.append(f"{name}: run {last.run_id} is still going")
            continue
        if (
            last is not None
            and last.status == DagsterRunStatus.FAILURE
            and all(last.tags.get(k) == v for k, v in tags.items())
        ):
            reasons.append(
                f"{name}: upgrading {_rev(at)} -> {head} failed in run {last.run_id}; fix "
                f"it, then materialize {ASSET} partition {name}"
            )
            continue
        requests.append(RunRequest(partition_key=name, tags=tags))
    return requests, reasons


# At least a minute, even where other sensors tick every few seconds (the stack): a deploy can
# wait that long, and a check that opens a connection per set needn't run more often.
MIN_INTERVAL_SECONDS = 60


@sensor(
    name=SENSOR,
    job=app_db_schemas_job,
    minimum_interval_seconds=max(sensor_interval_seconds(), MIN_INTERVAL_SECONDS),
    default_status=DefaultSensorStatus.RUNNING,
    description=f"Launches {ASSET} for each app schema behind its head.",
)
def app_db_schemas_pending(context: SensorEvaluationContext):
    requests, reasons = pending(context.instance, migrations.discover())
    for reason in reasons:
        context.log.info(reason)
    if requests:
        return SensorResult(run_requests=requests)
    return SkipReason("; ".join(reasons) or "Every app schema is at its head")


class DowngradeConfig(Config):
    set: str
    revision: str


@op(name="downgrade_schema")
def downgrade_app_schema_op(
    context: OpExecutionContext, config: DowngradeConfig
) -> None:
    ms = migrations.get(config.set)
    before = migrations.current(ms)
    migrations.downgrade(ms, config.revision)
    after = migrations.current(ms)
    context.log.info(f"{ms.name}: {_rev(before)} -> {_rev(after)}")


@job(
    name="downgrade_app_schema",
    description=(
        "Roll an app schema back to a revision. Config: set (e.g. catalog), revision (e.g. "
        f"0001, or base). Manual only. Stop {SENSOR} first, or it upgrades the set again."
    ),
)
def downgrade_app_schema():
    downgrade_app_schema_op()

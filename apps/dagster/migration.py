"""The DigitalOcean -> Azure copy, as assets (group `migration`). Temporary: deleted after the
cutover. The logic is dcpy.gde.migrate_runs; these only wire it to Dagster.

- `migration_plan`: lists DigitalOcean (reads only) and upserts one manifest row per folder to
  copy into `do_azure_migration.items` (DCPY_CATALOG_PG_URL), then registers a
  `migrated_recipes` partition per dataset id. Rerun it to pick up new versions: existing rows
  keep their status.
- `migrated_products`: one partition per product (DigitalOcean prefix), its published versions.
- `migrated_recipes`: one partition per dataset id: its root-set versions, their raw files, its
  private versions and inbox files.

Copies are dry runs unless `execute: true`; a dry run logs the rows it would copy and records
no materialization. Both copy assets are in the `migration` pool, which dagster.yaml limits to one
run at a time however it was launched (a backfill's runs queue): every run, with its copy
buffers, sits on the runner, and running out of memory there kills every run on it. A partition materializes when every row it copied finished; any failure
fails the run, and re-running the partition copies only what's still pending or failed.
Nightly (both stopped by default; start them in the UI): the schedule `migration_plan_nightly`
re-plans, and after every `migration_plan` materialization the sensor `migration_copies_after_plan`
requests an `execute: true` copy of each partition with pending or failed rows. The pool runs
them one at a time. Started by hand, each still works on its own.

DigitalOcean is DO_S3_ENDPOINT / DO_S3_ACCESS_KEY_ID / DO_S3_SECRET_ACCESS_KEY (as for the
do.edm.recipes.datasets connector), Azure the runner's AWS_* gateway.
"""

from dagster import (
    AllPartitionMapping,
    AssetDep,
    AssetExecutionContext,
    DefaultScheduleStatus,
    DefaultSensorStatus,
    DynamicPartitionsDefinition,
    Failure,
    Field,
    MaterializeResult,
    RunRequest,
    ScheduleDefinition,
    SensorEvaluationContext,
    SensorResult,
    SkipReason,
    StaticPartitionsDefinition,
    asset,
    define_asset_job,
    sensor,
)
from dcpy.gde import migrate_root_set

GROUP = "migration"
# Concurrency pool of the copies: dagster.yaml runs one at a time.
POOL = "migration"
products_partitions = StaticPartitionsDefinition(list(migrate_root_set.PRODUCTS))
recipes_partitions = DynamicPartitionsDefinition(name="migrated_recipes")

_COPY_CONFIG = {
    "execute": Field(bool, default_value=False, description="Copy; else log the rows"),
    "verify": Field(
        bool,
        default_value=False,
        description="Also check copied rows' stamped source ETags; they become verified",
    ),
    "workers": Field(int, default_value=4, description="Objects copied at once"),
}


def _buckets(config: dict):
    from dcpy.gde import migrate_do_to_azure as engine

    env = engine.buckets_from_env()
    return engine.Buckets(
        source_recipes=config.get("source_recipes_bucket") or env.source_recipes,
        source_private=config.get("source_private_bucket") or env.source_private,
        source_publishing=config.get("source_publishing_bucket")
        or env.source_publishing,
        dest_recipes=env.dest_recipes,
        dest_publishing=env.dest_publishing,
    )


def _root_folder() -> str:
    from dcpy.gde import registrations

    return registrations.recipes_root_folder()


@asset(
    name="migration_plan",
    group_name=GROUP,
    description=(
        "What the DigitalOcean -> Azure copy copies, one manifest row per folder "
        "(do_azure_migration.items): published product versions, the recipe versions any "
        "build used plus each dataset's latest, and the raw folders builds and recipes read "
        "straight from the raw store (dcpy.gde.migrate_root_set)."
    ),
    config_schema={
        # DigitalOcean's buckets, when they aren't DO_*_BUCKET or DigitalOcean's edm-* names
        # (the stack's stand-ins).
        "source_recipes_bucket": Field(str, default_value=""),
        "source_private_bucket": Field(str, default_value=""),
        "source_publishing_bucket": Field(str, default_value=""),
    },
)
def migration_plan(context: AssetExecutionContext) -> MaterializeResult:
    from dcpy.gde import migrate_do_to_azure as engine
    from dcpy.gde import migrate_manifest, migrate_runs

    config = context.op_execution_context.op_config
    try:
        migrate_manifest.pg_url()
    except migrate_manifest.ManifestNotConfigured as e:
        raise Failure(str(e)) from e
    migrate_manifest.ensure_schema()
    buckets = _buckets(config)
    source, _ = engine.dagster_clients(buckets)
    planned = migrate_runs.plan(source, buckets, recipes_root_folder=_root_folder())
    known = set(context.instance.get_dynamic_partitions(recipes_partitions.name))
    new = [k for k in planned.recipe_keys if k not in known]
    if new:
        context.instance.add_dynamic_partitions(recipes_partitions.name, new)
    context.log.info(f"Registered {len(new)} new migrated_recipes partitions")
    root = planned.root_set
    for name in root.untraceable:
        context.log.info(f"Published with no traceable inputs (copied anyway): {name}")
    archived = sum(len(v) for v in planned.archived.values())
    return MaterializeResult(
        metadata={
            "rows_added": planned.counts.added,
            "rows_reopened": planned.counts.reopened,
            "rows_unchanged": planned.counts.unchanged,
            "partitions_added": len(new),
            "root_set_versions": len(root.pairs),
            "root_set_build_used": len(root.build_used),
            "root_set_build_used_not_published": len(
                root.build_used - root.published_pairs
            ),
            "root_set_latest_only": len(root.latest_only),
            "archived_versions": archived,
            "untraceable_published_versions": root.untraceable,
            "unresolved_inputs": len(root.unresolved),
            "root_set_raw_inputs": len(root.raw),
            "unresolved_raw_inputs": sorted(f"{d}/{v}" for d, v in root.raw_unresolved),
            "manifest": migrate_manifest.totals_metadata(migrate_manifest.totals()),
        }
    )


def _copy(context: AssetExecutionContext, *, products: bool):
    from dcpy.gde import migrate_do_to_azure as engine
    from dcpy.gde import migrate_manifest, migrate_runs

    config = context.op_execution_context.op_config
    key = context.partition_key
    # The rows name the buckets; copy refuses rows within one bucket on one host.
    source, dest = engine.dagster_clients()
    result = migrate_runs.copy(
        source,
        dest,
        key,
        products=products,
        execute_=config["execute"],
        verify=config["verify"],
        workers=config["workers"],
        recipes_root_folder=_root_folder(),
    )
    metadata = {
        **result.metadata(),
        "manifest": migrate_manifest.totals_metadata(
            migrate_manifest.totals(key=key, products=products)
        ),
    }
    if not result.executed:
        context.log.info(f"Dry run: {metadata}")
        return
    if result.failures:
        raise Failure(
            f"{len(result.failures)} row(s) of {key} failed; re-run the partition to retry",
            metadata={**metadata, "failures": result.failures[:50]},
        )
    yield MaterializeResult(metadata=metadata)


@asset(
    name="migrated_products",
    group_name=GROUP,
    partitions_def=products_partitions,
    deps=[migration_plan],
    output_required=False,
    description=(
        "A product's published versions, copied from DigitalOcean "
        "(`<prefix>/publish/<version>/` -> `<product>/<version>/published/build/`)."
    ),
    config_schema=_COPY_CONFIG,
    pool=POOL,
)
def migrated_products(context: AssetExecutionContext):
    yield from _copy(context, products=True)


@asset(
    name="migrated_recipes",
    group_name=GROUP,
    partitions_def=recipes_partitions,
    deps=[
        migration_plan,
        AssetDep(migrated_products, partition_mapping=AllPartitionMapping()),
    ],
    output_required=False,
    description=(
        "A dataset's root-set versions, their raw files, its private versions and inbox "
        "files, copied from DigitalOcean."
    ),
    config_schema=_COPY_CONFIG,
    pool=POOL,
)
def migrated_recipes(context: AssetExecutionContext):
    yield from _copy(context, products=False)


assets = [migration_plan, migrated_products, migrated_recipes]


migration_plan_job = define_asset_job("migration_plan_job", selection=[migration_plan])

migration_plan_nightly = ScheduleDefinition(
    name="migration_plan_nightly",
    job=migration_plan_job,
    cron_schedule="0 1 * * *",
    execution_timezone="America/New_York",
    default_status=DefaultScheduleStatus.STOPPED,
    description="Re-plans the copy nightly; migration_copies_after_plan then copies what's new.",
)


@sensor(
    name="migration_copies_after_plan",
    asset_selection=[migrated_products, migrated_recipes],
    minimum_interval_seconds=60,
    default_status=DefaultSensorStatus.STOPPED,
    description=(
        "After each migration_plan materialization, an execute: true copy of every partition "
        "with pending or failed rows (queued one at a time by the migration pool)."
    ),
)
def migration_copies_after_plan(context: SensorEvaluationContext):
    from dcpy.gde import migrate_manifest

    records = context.instance.fetch_materializations(
        migration_plan.key, limit=1
    ).records
    plan = records[0] if records else None
    if plan is None:
        return SkipReason("migration_plan hasn't materialized")
    if context.cursor and int(context.cursor) >= plan.storage_id:
        return SkipReason("No migration_plan materialization since the last copies")
    known = {
        migrated_products: set(products_partitions.get_partition_keys()),
        migrated_recipes: set(
            context.instance.get_dynamic_partitions(recipes_partitions.name)
        ),
    }
    requests = []
    for asset_def, partitions in known.items():
        name = asset_def.key.to_user_string()
        keys = migrate_manifest.keys(
            products=asset_def is migrated_products, statuses=("pending", "failed")
        )
        for key in keys:
            if key not in partitions:
                context.log.warning(f"{name}: no partition {key}, not copied")
                continue
            requests.append(
                RunRequest(
                    run_key=f"{plan.storage_id}:{name}:{key}",
                    asset_selection=[asset_def.key],
                    partition_key=key,
                    run_config={"ops": {name: {"config": {"execute": True}}}},
                )
            )
    return SensorResult(run_requests=requests, cursor=str(plan.storage_id))

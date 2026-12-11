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
no materialization. The jobs `migrate_products` and `migrate_recipes` copy by default
(`execute: true`), run in one process each, and carry the `migration` tag, which dagster.yaml lets
run one at a time: launch and backfill copies from them. Every run's process, with its copy
buffers, sits on the runner, and running out of memory there kills every run on it. A partition materializes when every row it copied finished; any failure
fails the run, and re-running the partition copies only what's still pending or failed.
No schedules or sensors: launched by hand.

DigitalOcean is DO_S3_ENDPOINT / DO_S3_ACCESS_KEY_ID / DO_S3_SECRET_ACCESS_KEY (as for the
do.edm.recipes.datasets connector), Azure the runner's AWS_* gateway.
"""

from dagster import (
    AllPartitionMapping,
    AssetDep,
    AssetExecutionContext,
    DynamicPartitionsDefinition,
    Failure,
    Field,
    MaterializeResult,
    StaticPartitionsDefinition,
    asset,
    define_asset_job,
    in_process_executor,
)
from dcpy.gde import migrate_root_set

GROUP = "migration"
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
        "build used plus each dataset's latest (dcpy.gde.migrate_root_set)."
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
)
def migrated_recipes(context: AssetExecutionContext):
    yield from _copy(context, products=False)


assets = [migration_plan, migrated_products, migrated_recipes]


def _copy_job(name: str, asset_def, partitions_def):
    return define_asset_job(
        name,
        selection=[asset_def],
        partitions_def=partitions_def,
        # One step per run: a step subprocess would only double the run's memory.
        executor_def=in_process_executor,
        tags={"migration": "copy"},
        config={"ops": {asset_def.key.to_user_string(): {"config": {"execute": True}}}},
        description=(
            f"Copies {asset_def.key.to_user_string()} partitions (execute: true; set it false "
            "for a dry run). One at a time: the `migration` tag's limit in dagster.yaml."
        ),
    )


jobs = [
    _copy_job("migrate_products", migrated_products, products_partitions),
    _copy_job("migrate_recipes", migrated_recipes, recipes_partitions),
]

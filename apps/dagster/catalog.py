"""version_catalog: refreshes the `ingest` rows of the version catalog from the datasets store.
destination_versions: refreshes its `destination` and `published` rows (what's live on each
product's destinations, e.g. Open Data and Bytes, and published versions).

The catalog (dcpy.services.catalog, in the database DCPY_CATALOG_PG_URL points at) is
what build planning and the ingest mirror sensor read instead of listing the store. Ingests write
their archives through to it (dcpy-services' handler for lifecycle's DatasetsArchived event);
this sweep catches everything else (bulk copies, ingests without the catalog configured,
deletions) and runs daily. Unpartitioned, and independent of the ingest assets.
"""

import time

from app_schemas import require_at_head

from dagster import (
    AssetExecutionContext,
    DefaultScheduleStatus,
    Failure,
    MaterializeResult,
    ScheduleDefinition,
    asset,
)


def catalog_stores() -> list[str]:
    """DCPY_CATALOG_STORES (e.g. the store ingest writes to plus the read-only one builds still
    read inputs from), else the connector ingest writes to."""
    from dcpy.lifecycle import config
    from dcpy.services.catalog import ingest_versions

    return ingest_versions.stores(
        [config.connector_name("ingest", "default_datasets_connector")]
    )


@asset(
    name="version_catalog",
    group_name="catalog",
    description=(
        "Which versions of each ingest dataset exist in the datasets store(s), in the "
        "version catalog's catalog.versions table."
    ),
)
def version_catalog(context: AssetExecutionContext) -> MaterializeResult:
    from dcpy.connectors.ingest_datastore import Connector as IngestDatastore
    from dcpy.lifecycle.connector_registry import connectors
    from dcpy.services import catalog
    from dcpy.services.catalog import ingest_versions

    if not catalog.is_configured():
        raise Failure(f"{catalog.CATALOG_PG_URL_ENV_VAR} isn't set on the runner")

    # Migrated by app_db_schemas, never here.
    require_at_head("catalog")
    start = time.monotonic()
    metadata: dict = {}
    failed: list[str] = []
    for store in catalog_stores():
        try:
            result = ingest_versions.refresh_store(
                connectors[store, IngestDatastore], store
            )
        except Exception as e:
            context.log.error(f"Refreshing {store} failed: {e}")
            failed.append(store)
            continue
        for error in result.stats.errors[:20]:
            context.log.warning(f"{store}: {error}")
        metadata[store] = {
            "versions": result.stats.versions,
            "added": result.counts.added,
            "updated": result.counts.updated,
            "removed": result.counts.removed,
            "configs_read": result.stats.configs_read,
            "errors": len(result.stats.errors),
            "seconds": round(result.seconds, 1),
        }
        context.log.info(f"{store}: {metadata[store]}")

    metadata["duration_seconds"] = round(time.monotonic() - start, 1)
    if failed:
        raise Failure(
            f"Couldn't refresh {', '.join(failed)}; see the log",
            metadata=metadata,
        )
    return MaterializeResult(metadata=metadata)


version_catalog_daily = ScheduleDefinition(
    name="version_catalog_daily",
    target=version_catalog,
    cron_schedule="0 6 * * *",
    execution_timezone="America/New_York",
    default_status=DefaultScheduleStatus.RUNNING,
)


@asset(
    name="destination_versions",
    group_name="catalog",
    description=(
        "What's live on each product's destinations (e.g. Open Data, Bytes) and each product's "
        "published versions, in the version catalog's catalog.versions table."
    ),
)
def destination_versions(context: AssetExecutionContext) -> MaterializeResult:
    from dcpy.services import catalog
    from dcpy.services.catalog import destination_versions as dv

    if not catalog.is_configured():
        raise Failure(f"{catalog.CATALOG_PG_URL_ENV_VAR} isn't set on the runner")
    require_at_head("catalog")
    results = dv.refresh()
    for domain, r in results.items():
        for error in r.errors:
            context.log.warning(f"{domain}: can't list {error}")
    metadata = {
        domain: {
            "listed": r.listed,
            "added": r.counts.added,
            "updated": r.counts.updated,
            "errors": len(r.errors),
            "seconds": round(r.seconds, 1),
        }
        for domain, r in results.items()
    }
    return MaterializeResult(metadata=metadata)


destination_versions_nightly = ScheduleDefinition(
    name="destination_versions_nightly",
    target=destination_versions,
    cron_schedule="0 2 * * *",
    execution_timezone="America/New_York",
    default_status=DefaultScheduleStatus.RUNNING,
)

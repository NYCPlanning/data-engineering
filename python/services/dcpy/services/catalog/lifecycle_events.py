"""The catalog's dcpy.lifecycle.events handler (entry point `dcpy.lifecycle.event_handlers`).

On DatasetsArchived, re-reads what's archived for those datasets and updates their rows. On
DatasetDistributed, re-reads what's live on that destination and updates its rows. On
VersionPublished, re-lists that product's published versions. Does nothing
when the catalog isn't configured. Lifecycle logs anything raised here as a warning, and the next
full refresh (ingest_versions.refresh_store, destination_versions.refresh) picks up whatever was
missed.
"""

from dcpy.connectors.ingest_datastore import Connector as IngestDatastore
from dcpy.lifecycle import events
from dcpy.lifecycle.connector_registry import connectors
from dcpy.utils.logging import logger

from . import db, destination_versions, ingest_versions


def record_archived(event: events.DatasetsArchived) -> db.WriteCounts:
    keys = sorted({d.key for d in event.datasets})
    counts = ingest_versions.record_keys(
        connectors[event.store, IngestDatastore], event.store, keys
    )
    logger.info(
        f"Catalog: recorded {', '.join(keys)} in {event.store}: {counts.added} added, "
        f"{counts.updated} updated, {counts.unchanged} unchanged"
    )
    return counts


def record_distributed(
    event: events.DatasetDistributed,
) -> destination_versions.RefreshResult:
    """Re-list the destination rather than trust the event: an unpublished distribution (an open
    Socrata revision) leaves what's live as it was."""
    key = f"{event.product}.{event.dataset}.{event.destination_id}"
    dests = [
        d
        for d in destination_versions.destinations(products=[event.product])
        if d.key == key and d.store == event.store
    ] or [
        destination_versions.Destination(
            store=event.store,
            product=event.product,
            dataset=event.dataset,
            destination_id=event.destination_id,
        )
    ]
    result = destination_versions.record_destinations(dests)
    for error in result.errors:
        logger.warning(f"Catalog: {error}")
    logger.info(
        f"Catalog: recorded {event.store} {key}: {result.counts.added} added, "
        f"{result.counts.updated} updated, {result.counts.unchanged} unchanged"
    )
    return result


def record_published(
    event: events.VersionPublished,
) -> destination_versions.RefreshResult:
    """Re-list the product's published versions from the store the event names."""
    return destination_versions.refresh_published([event.product], store=event.store)


def handle(event: events.Event) -> None:
    if not db.is_configured():
        return
    if isinstance(event, events.DatasetsArchived) and event.datasets:
        record_archived(event)
    elif isinstance(event, events.DatasetDistributed):
        record_distributed(event)
    elif isinstance(event, events.VersionPublished):
        record_published(event)

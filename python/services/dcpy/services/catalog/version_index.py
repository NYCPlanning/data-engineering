"""Build planning's inputs from the catalog, as a dcpy.lifecycle.builds.version_index.VersionIndex.

One query for every input. Any input the catalog can't answer for exactly (no row, a row from a
different bucket or root folder, a row whose config.json couldn't be read) is left to the bucket,
and so is everything when the catalog is unreachable.
"""

from collections.abc import Sequence
from datetime import datetime

from dcpy import configuration
from dcpy.connectors.ingest_datastore import DatasetType
from dcpy.lifecycle import dataset_versions, versions
from dcpy.lifecycle.builds.version_index import InputRequest, ResolvedInput
from dcpy.lifecycle.stores import recipes
from dcpy.utils.logging import logger

from . import db, ingest_versions
from .db import VersionRow


def _expected_location(key: str, version: str) -> str:
    """Where dcpy.lifecycle.stores.recipes looks for this version, as a catalog location."""
    return f"s3://{configuration.RECIPES_BUCKET}/{recipes.s3_folder_path(recipes.DatasetKey(id=key, version=version))}/"


def _resolved(
    row: VersionRow, preferences: Sequence[DatasetType]
) -> ResolvedInput | None:
    """Everything planning reads from the bucket for this row, or None to read it there.

    None also when the archive has none of the preferred file types, so the bucket path
    raises its usual error.
    """
    if ingest_versions.CONFIG_ERROR in row.details:
        return None
    if ingest_versions.ARCHIVED_AT_ISO not in row.details:
        return None
    file_type = next((t for t in preferences if t.value in row.file_types), None)
    if file_type is None:
        return None
    archived_iso = row.details[ingest_versions.ARCHIVED_AT_ISO]
    return ResolvedInput(
        version=row.version,
        file_type=file_type,
        name=row.details.get(ingest_versions.NAME),
        # The date in the offset the archive was written with, as the bucket path gives it.
        archive_date=datetime.fromisoformat(archived_iso).date()
        if archived_iso
        else None,
        url=row.details.get(ingest_versions.URL),
    )


class CatalogVersionIndex:
    """Reads the catalog's `ingest` rows for the store planning resolves inputs from."""

    def __init__(self, conn_url: str | None = None):
        self._conn_url = conn_url

    @staticmethod
    def from_rows(
        rows: Sequence[VersionRow],
        inputs: Sequence[InputRequest],
        preferences: Sequence[DatasetType],
    ) -> list[ResolvedInput | None]:
        # Only rows for the folder the bucket path would read.
        by_version = {
            (r.key, r.version): r
            for r in rows
            if r.location == _expected_location(r.key, r.version)
        }
        archived: dict[str, dict[str, datetime | None]] = {}
        for r in by_version.values():
            archived.setdefault(r.key, {})[r.version] = r.archived_at

        def freshest(key: str) -> str | None:
            # Left to the bucket, whose listing raises the same error with the full story.
            try:
                return versions.freshest(
                    archived.get(key, {}),
                    key=key,
                    archived=archived.get(key, {}),
                    scheme=dataset_versions.declared_scheme(key),
                )
            except (LookupError, ValueError):
                return None

        results: list[ResolvedInput | None] = []
        for i in inputs:
            version = freshest(i.key) if i.version == versions.FRESHEST else i.version
            row = by_version.get((i.key, version)) if version else None
            results.append(_resolved(row, preferences) if row else None)
        return results

    def resolve(
        self,
        source: str,
        inputs: Sequence[InputRequest],
        file_type_preference: Sequence[DatasetType],
    ) -> list[ResolvedInput | None]:
        if not inputs or not (self._conn_url or db.is_configured()):
            return [None] * len(inputs)
        try:
            rows = db.query(
                ingest_versions.DOMAIN,
                store=source,
                keys=sorted({i.key for i in inputs}),
                conn_url=self._conn_url,
            )
        except Exception as e:
            logger.warning(
                f"Catalog unavailable, resolving inputs from the bucket: {e}"
            )
            return [None] * len(inputs)
        return self.from_rows(rows, inputs, file_type_preference)


def archived_versions(store: str) -> dict[str, dict[str, datetime | None]] | None:
    """{dataset: {version: archived at}} for `store` from the catalog, for
    dcpy.lifecycle.scripts.version_health (a `dcpy.lifecycle.version_listings` entry point).
    None, leaving the store to its connector, when the catalog isn't configured or reachable,
    or has no rows for it. Only rows for the folder the bucket path would read count."""
    if not db.is_configured():
        return None
    try:
        rows = db.query(ingest_versions.DOMAIN, store=store)
    except Exception as e:
        logger.warning(f"Catalog unavailable, listing {store} instead: {e}")
        return None
    archived: dict[str, dict[str, datetime | None]] = {}
    for r in rows:
        if r.location == _expected_location(r.key, r.version):
            archived.setdefault(r.key, {})[r.version] = r.archived_at
    return archived or None


def archived_since(
    store: str, keys: Sequence[str], since: datetime | None
) -> tuple[dict[str, dict[str, datetime | None]], datetime | None] | None:
    """Versions of `keys` in `store` the catalog first saw after `since` (all of them when
    None), and when it first saw the newest of those, for
    dcpy.lifecycle.dataset_versions.archived_since (a `dcpy.lifecycle.archive_feeds` entry
    point). None, leaving the store to its listing, when the catalog isn't configured or
    reachable. Only rows for the folder the bucket path would read count."""
    if not db.is_configured():
        return None
    try:
        rows = db.query(
            ingest_versions.DOMAIN, store=store, keys=keys, first_seen_after=since
        )
    except Exception as e:
        logger.warning(f"Catalog unavailable, listing {store} instead: {e}")
        return None
    archived: dict[str, dict[str, datetime | None]] = {}
    newest: datetime | None = None
    for r in rows:
        if r.first_seen_at and (newest is None or r.first_seen_at > newest):
            newest = r.first_seen_at
        if r.location == _expected_location(r.key, r.version):
            archived.setdefault(r.key, {})[r.version] = r.archived_at
    return archived, newest

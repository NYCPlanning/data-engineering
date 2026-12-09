"""Catalog rows for the `ingest` domain: processed datasets in an ingest datastore.

A row is a `<key>/<version>/` folder with a config.json (what ingest writes with the data, and
what ingest_datastore.Connector.list_archived_versions counts). Library archives set aside as
`<version>_library/`, and DigitalOcean's `latest/` pointer folders, aren't versions. A key's
`is_latest` row is its most recently archived version (by archived_at, as
ingest_datastore.Connector.get_latest_version picks it); nothing reads a pointer folder.

A refresh lists the store once, then reads config.json only for versions that are new or whose
config.json changed since the last refresh.
"""

import json
import os
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Callable, Iterable, Sequence

from dcpy.connectors.ingest_datastore import (
    LEGACY_POINTER_FOLDER,
    DatasetType,
    archive_timestamp_from_config,
    config_filename,
)
from dcpy.connectors.ingest_datastore import Connector as IngestDatastore
from dcpy.utils import s3_metadata
from dcpy.utils.logging import logger

from .db import VersionRow, WriteCounts, query, sync_store, upsert

DOMAIN = "ingest"
# Comma-separated registry names of the ingest datastores a full refresh sweeps, e.g. the one
# ingest writes to plus any read-only store builds still read inputs from.
STORES_ENV_VAR = "DCPY_CATALOG_STORES"
# Concurrent config.json reads during a refresh.
MAX_WORKERS = 16

# details keys
NAME = "name"
URL = "url"
# archived_at as the config wrote it, with its own UTC offset: timestamptz keeps the instant but
# not the offset, and a build's archive_date is the date in the original offset.
ARCHIVED_AT_ISO = "archived_at_iso"
# config.json's LastModified when it was last read, to skip rereading an unchanged one
CONFIG_MODIFIED = "config_modified"
CONFIG_ERROR = "config_error"

Files = dict[
    str, datetime | None
]  # file path under the version folder -> last modified


def group_listing(
    listing: Iterable[tuple[str, datetime | None]],
) -> dict[str, dict[str, Files]]:
    """{key: {folder: {file: last modified}}} from (path, last modified) pairs relative to the
        store's root, for `<key>/<folder>/<file...>`. Folders include `_library` ones (and, on
    DigitalOcean, `latest`)."""
    grouped: dict[str, dict[str, Files]] = {}
    for path, modified in listing:
        parts = path.split("/", 2)
        if len(parts) != 3 or not parts[2]:
            continue
        key, folder, file = parts
        grouped.setdefault(key, {}).setdefault(folder, {})[file] = modified
    return grouped


def is_version_folder(folder: str, files: Files) -> bool:
    return (
        folder != LEGACY_POINTER_FOLDER
        and not folder.endswith("_library")
        and config_filename in files
    )


def file_types(files: Iterable[str]) -> list[str]:
    """Dataset types of the files, by extension, as dcpy.lifecycle.stores.recipes.get_file_types
    sees them."""
    types = {DatasetType.from_extension(Path(f).suffix.strip(".")) for f in files}
    return sorted(t.value for t in types if t is not None)


def _iso(dt: datetime | None) -> str | None:
    return dt.isoformat() if dt else None


def details_from_config(config: dict) -> dict:
    attributes = config.get("attributes") or {}
    return {NAME: attributes.get("name"), URL: attributes.get("url")}


def archived_at(
    config: dict | None,
    date_created: Callable[[], str | None],
    last_modified: datetime | None,
) -> datetime | None:
    """Same order as dcpy.lifecycle.stores.recipes.get_archive_date: the config's run timestamp,
    then config.json's date-created metadata (only looked up if needed), then its LastModified."""
    if config and (timestamp := archive_timestamp_from_config(config)):
        return timestamp
    if created := date_created():
        return datetime.fromisoformat(created)
    return last_modified


def location(datastore: IngestDatastore, key: str, version: str) -> str:
    root = str(datastore.storage.storage.root_path).rstrip("/")
    return f"{root}/{key}/{version}/"


def row_for_archive(
    *,
    store: str,
    location: str | None,
    key: str,
    version: str,
    config: dict,
    files: Iterable[str],
    is_latest: bool = False,
    archived: datetime | None = None,
    config_modified: datetime | None = None,
) -> VersionRow:
    archived = archived or archive_timestamp_from_config(config)
    details = details_from_config(config)
    details[ARCHIVED_AT_ISO] = _iso(archived)
    if config_modified:
        details[CONFIG_MODIFIED] = _iso(config_modified)
    return VersionRow(
        domain=DOMAIN,
        store=store,
        key=key,
        version=version,
        location=location,
        file_types=file_types(files),
        archived_at=archived,
        is_latest=is_latest,
        details=details,
    )


@dataclass
class SweepStats:
    versions: int = 0
    configs_read: int = 0
    errors: list[str] = field(default_factory=list)


def sweep(
    datastore: IngestDatastore,
    store: str,
    previous: Iterable[VersionRow] = (),
    *,
    keys: Iterable[str] | None = None,
    max_workers: int = MAX_WORKERS,
) -> tuple[list[VersionRow], SweepStats]:
    """Every version in the datastore as a catalog row, from one listing (one per key, with
    `keys`). `previous` (the catalog's current rows for this store) saves rereading unchanged
    config.json files."""
    stats = SweepStats()
    known = {(r.key, r.version): r for r in previous}
    storage = datastore.storage
    listing = (
        storage.list_files("")
        if keys is None
        else (item for key in keys for item in storage.list_files(key))
    )
    grouped = group_listing(listing)

    def read_config(path: str) -> dict:
        return json.loads(storage.read_bytes(path))

    # What needs reading: new or changed version configs.
    to_read: list[tuple[str, str]] = []
    for key, folders in grouped.items():
        for folder, files in folders.items():
            if not is_version_folder(folder, files):
                continue
            stats.versions += 1
            prior = known.get((key, folder))
            modified = _iso(files[config_filename])
            if not (
                prior
                and modified
                and prior.details.get(CONFIG_MODIFIED) == modified
                and CONFIG_ERROR not in prior.details
            ):
                to_read.append((key, folder))

    def read_version(item: tuple[str, str]) -> tuple[tuple[str, str], dict | Exception]:
        key, version = item
        try:
            return item, read_config(f"{key}/{version}/{config_filename}")
        except Exception as e:  # recorded on the row, not fatal to the sweep
            return item, e

    with ThreadPoolExecutor(max_workers=max_workers) as pool:
        configs = dict(pool.map(read_version, to_read))
    stats.configs_read = len(configs)

    def date_created(key: str, version: str) -> Callable[[], str | None]:
        def lookup() -> str | None:
            try:
                metadata = storage.get_metadata(f"{key}/{version}/{config_filename}")
                return metadata.get(s3_metadata.DATE_CREATED)
            except Exception:
                return None

        return lookup

    rows: list[VersionRow] = []
    for key, folders in grouped.items():
        for version, files in folders.items():
            if not is_version_folder(version, files):
                continue
            config_modified = files[config_filename]
            if (key, version) in configs:
                config = configs[(key, version)]
                if isinstance(config, Exception):
                    stats.errors.append(f"{key}/{version}: {config}")
                    row = row_for_archive(
                        store=store,
                        location=location(datastore, key, version),
                        key=key,
                        version=version,
                        config={},
                        files=files,
                        archived=config_modified,
                    )
                    row.details[CONFIG_ERROR] = str(config)
                else:
                    row = row_for_archive(
                        store=store,
                        location=location(datastore, key, version),
                        key=key,
                        version=version,
                        config=config,
                        files=files,
                        archived=archived_at(
                            config, date_created(key, version), config_modified
                        ),
                        config_modified=config_modified,
                    )
            else:
                prior = known[(key, version)]
                row = VersionRow(
                    domain=DOMAIN,
                    store=store,
                    key=key,
                    version=version,
                    location=location(datastore, key, version),
                    file_types=file_types(files),
                    archived_at=prior.archived_at,
                    details=dict(prior.details),
                )
            rows.append(row)
    mark_latest(rows)
    return rows, stats


def mark_latest(rows: list[VersionRow]) -> None:
    """Set is_latest on each key's most recently archived row (by archived_at), and no other.
    A key with an undated row has no latest: which is newest can't be told."""
    by_key: dict[str, list[VersionRow]] = {}
    for row in rows:
        row.is_latest = False
        by_key.setdefault(row.key, []).append(row)
    for key_rows in by_key.values():
        if all(r.archived_at for r in key_rows):
            max(key_rows, key=lambda r: _aware(r.archived_at)).is_latest = True


def _aware(dt: datetime | None) -> datetime:
    assert dt is not None
    return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)


def stores(default: Sequence[str]) -> list[str]:
    """The stores a full refresh sweeps: DCPY_CATALOG_STORES when set, else `default`."""
    names = [n.strip() for n in os.environ.get(STORES_ENV_VAR, "").split(",")]
    return [n for n in names if n] or list(default)


@dataclass
class RefreshResult:
    store: str
    counts: WriteCounts
    stats: SweepStats
    seconds: float


def refresh_store(
    datastore: IngestDatastore, store: str, *, conn_url: str | None = None
) -> RefreshResult:
    """Sweep one ingest datastore and make the catalog's `ingest` rows for it match."""
    start = time.monotonic()
    previous = query(DOMAIN, store=store, conn_url=conn_url)
    rows, stats = sweep(datastore, store, previous)
    counts = sync_store(DOMAIN, store, rows, conn_url=conn_url)
    seconds = time.monotonic() - start
    logger.info(
        f"Catalog: {store}: {stats.versions} version(s), {counts.added} added, "
        f"{counts.updated} updated, {counts.removed} removed, {stats.configs_read} config(s) "
        f"read, {len(stats.errors)} error(s), {seconds:.1f}s"
    )
    return RefreshResult(store=store, counts=counts, stats=stats, seconds=seconds)


def record_keys(
    datastore: IngestDatastore,
    store: str,
    keys: Iterable[str],
    *,
    conn_url: str | None = None,
) -> WriteCounts:
    """Bring the catalog's rows for these keys up to date with the datastore, reading what's
    archived rather than trusting the caller: an ingest that found its version already archived
    leaves the existing config.json in place. Versions gone from the store are left for the next
    refresh_store."""
    keys = sorted(set(keys))
    previous = query(DOMAIN, store=store, keys=keys, conn_url=conn_url)
    rows, stats = sweep(datastore, store, previous, keys=keys)
    for error in stats.errors:
        logger.warning(f"Catalog: {store}: {error}")
    return upsert(rows, conn_url=conn_url)

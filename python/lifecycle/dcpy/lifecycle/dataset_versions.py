"""A dataset's versions in a store, sorted by `versions.eligibility`: the ones `latest` and
`freshest` choose from, and the ones they skip.

An ingest template may name the scheme its versions are in (`version_scheme: school_year`).
Then only that scheme's versions are eligible, for every dataset the template archives.

`archived_since` feeds an orchestrator what's been archived, a batch at a time: from a feed an
installed package provides through the `dcpy.lifecycle.archive_feeds` entry point group
(dcpy-services' catalog, when it's configured), otherwise from the store's listing:

    [project.entry-points."dcpy.lifecycle.archive_feeds"]
    catalog = "my.package.module:archived_since"

A feed takes a store's registry name, dataset ids and a time (or None), and returns
({dataset: {version: archived at}} for the versions it first saw after that time, the time it
last saw one or None), or None to leave the store to its listing."""

from __future__ import annotations

import functools
import json
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from importlib.metadata import entry_points
from pathlib import Path

import jinja2
import yaml

from dcpy.connectors import ingest_datastore
from dcpy.lifecycle import config, connectivity, product_versions, versions
from dcpy.lifecycle.connector_registry import connectors
from dcpy.utils.logging import logger

VERSION_SCHEME_FIELD = "version_scheme"


def _read_template(path: Path) -> dict:
    env = jinja2.Environment(undefined=jinja2.ChainableUndefined)
    return yaml.safe_load(env.from_string(path.read_text()).render()) or {}


def template_dataset_ids(template: dict) -> list[str]:
    """The datasets a template archives: its own id, or each of its `datasets:`."""
    if "datasets" in template:
        return [d["id"] for d in template["datasets"] if "id" in d]
    return [template["id"]] if "id" in template else []


def datasets_of(template: str, template_dir: Path | None = None) -> list[str]:
    """The datasets ingest template `template` archives."""
    template_dir = template_dir or connectivity.template_directory()
    return template_dataset_ids(_read_template(template_dir / f"{template}.yml"))


def template_datasets(template_dir: Path | None = None) -> dict[str, list[str]]:
    """{template id: the dataset ids it archives} for every ingest template."""
    template_dir = template_dir or connectivity.template_directory()
    return {
        path.stem: template_dataset_ids(_read_template(path))
        for path in sorted(template_dir.glob("*.yml"))
    }


def read_declared_schemes(template_dir: Path) -> dict[str, str]:
    """{dataset id: version_scheme} for every dataset whose ingest template declares one, read
    now (declared_schemes caches it)."""
    declared: dict[str, str] = {}
    if not template_dir.is_dir():
        return declared
    for path in sorted(template_dir.glob("*.yml")):
        text = path.read_text()
        if VERSION_SCHEME_FIELD not in text:
            continue
        template = _read_template(path)
        if scheme := template.get(VERSION_SCHEME_FIELD):
            for ds in template_dataset_ids(template):
                declared[ds] = scheme
    return declared


_declared_schemes = functools.cache(read_declared_schemes)


def declared_schemes(template_dir: Path | None = None) -> dict[str, str]:
    """{dataset id: version_scheme} for every dataset whose ingest template declares one.
    Read once per template directory."""
    return dict(
        _declared_schemes((template_dir or connectivity.template_directory()).resolve())
    )


def declared_scheme(dataset_id: str, template_dir: Path | None = None) -> str | None:
    return declared_schemes(template_dir).get(dataset_id)


def versioning(
    dataset_id: str, template_dir: Path | None = None
) -> product_versions.ProductVersioning:
    """`dataset_id`'s versioning: its template's declared version_scheme, no cadence.
    Undeclared when the template names none."""
    return product_versions.ProductVersioning(
        dataset_id, scheme_name=declared_scheme(dataset_id, template_dir)
    )


def grid(
    dataset_id: str,
    archived: Sequence[str],
    today: date | None = None,
    template_dir: Path | None = None,
) -> list[str]:
    """`dataset_id`'s grid, the versions it's expected to have, oldest first: from its first
    archived version in its template's version_scheme through today's, plus one ahead (the
    product grid's rule, ProductVersioning.grid). Empty without a declared scheme or an
    archived version in it. ValueError when the scheme has no successor rule."""
    return versioning(dataset_id, template_dir).grid(archived, today)


def eligibility(
    connector, key: str, *, source: str = "", template_dir: Path | None = None
) -> versions.Eligibility:
    """`key`'s versions in `connector`, sorted into eligible and skipped. In an ingest
    datastore, the template's declared scheme applies, and archive times are read (one per
    version) only when the versions are in several schemes. Elsewhere (published products)
    there are no archive times, and the product metadata's declared version_scheme applies,
    when there is one."""
    is_ingest = isinstance(connector, ingest_datastore.Connector)
    return versions.eligibility(
        connector.list_versions(key),
        key=f"{key} in {source}" if source else key,
        archived=(lambda: connector.get_archive_dates(key)) if is_ingest else None,
        scheme=declared_scheme(key, template_dir)
        if is_ingest
        else product_versions.declared_scheme(key),
    )


def missing_file_type(
    connector: ingest_datastore.Connector,
    key: str,
    version: str,
    *,
    file_type: ingest_datastore.DatasetType | None,
    preferences: Sequence[ingest_datastore.DatasetType],
    source: str = "",
) -> str | None:
    """Why `version` has no file a build could load, or None when it has one: the file
    type asked for, or any of `preferences` when none is. Names the files present and the
    newest eligible version that has it."""
    wanted = {file_type} if file_type else set(preferences)
    if connector.get_file_types(key, version) & wanted:
        return None
    asked = file_type.value if file_type else "/".join(t.value for t in preferences)
    present = ", ".join(connector.get_file_names(key, version)) or "none"
    message = f"{key} {version} has no {asked} file (files: {present})"
    try:
        e = eligibility(connector, key, source=source)
        for v in sorted(e.eligible, key=lambda v: e.eligible[v], reverse=True):
            if v != version and connector.get_file_types(key, v) & wanted:
                return f"{message}; the newest version that has one is {v}"
    except (LookupError, ValueError, TypeError):
        pass
    return f"{message}; no other version has one"


def freshest(
    connector, key: str, *, source: str = "", template_dir: Path | None = None
) -> str:
    """The highest eligible version of `key` in `connector` (versions.freshest)."""
    e = eligibility(connector, key, source=source, template_dir=template_dir)
    e.log_skipped("Freshest version")
    return e.freshest


def latest(
    connector: ingest_datastore.Connector,
    key: str,
    *,
    template_dir: Path | None = None,
) -> str:
    """The most recently archived eligible version of `key` (versions.latest)."""
    return versions.latest(
        connector.get_archive_dates(key),
        key=key,
        scheme=declared_scheme(key, template_dir),
    )


## What's been archived, for an orchestrator to mirror

ARCHIVE_FEEDS_ENTRY_POINT_GROUP = "dcpy.lifecycle.archive_feeds"
# Datasets listed per call without a feed: one recursive listing each, so a call stays well
# inside a sensor's time limit.
DEFAULT_LISTING_BATCH = 25
# A feed is asked again for this much before its cursor: a version recorded by a transaction
# that committed late still turns up. Callers skip what they've seen.
FEED_OVERLAP = timedelta(minutes=10)

Archived = dict[str, dict[str, "datetime | None"]]
Feed = Callable[
    [str, Sequence[str], "datetime | None"], "tuple[Archived, datetime | None] | None"
]


@dataclass(frozen=True)
class ArchivedSince:
    archived: Archived  # {dataset: {version: archived at}}
    datasets: list[str]  # the datasets this call covered
    cursor: str  # pass to the next call
    listed_from: str  # the feed's entry point name, or "connector listing"


def _load_cursor(cursor: str | None) -> tuple[datetime | None, int]:
    try:
        state = json.loads(cursor) if cursor else {}
        since = datetime.fromisoformat(state["since"]) if state.get("since") else None
        return since, int(state.get("next") or 0)
    except (ValueError, TypeError, KeyError, AttributeError):
        return None, 0


def _dump_cursor(since: datetime | None, next_index: int) -> str:
    return json.dumps(
        {"since": since.isoformat() if since else None, "next": next_index}
    )


def _feed(
    store: str, keys: Sequence[str], since: datetime | None
) -> tuple[Archived, datetime | None, str] | None:
    for ep in entry_points(group=ARCHIVE_FEEDS_ENTRY_POINT_GROUP):
        try:
            fed = ep.load()(store, keys, since)
        except Exception as e:
            logger.warning(f"Archive feed {ep.name} failed for {store}: {e}")
            continue
        if fed is not None:
            archived, newest = fed
            return archived, newest, ep.name
    return None


def archived_since(
    dataset_ids: Sequence[str],
    cursor: str | None = None,
    *,
    store: str | None = None,
    batch_size: int = DEFAULT_LISTING_BATCH,
) -> ArchivedSince:
    """Archived versions of `dataset_ids` in `store` (default: ingest's datasets store), for
    a caller polling with the cursor each call returns.

    With a feed (see the module docstring), every dataset in one call: the versions first seen
    since the cursor's time, less FEED_OVERLAP. Without one, the next `batch_size` datasets
    from the cursor's position, round-robin, with all their versions. Either way a version can
    come back more than once; callers skip what they've already recorded."""
    store = store or config.connector_name("ingest", "default_datasets_connector")
    ids = sorted(set(dataset_ids))
    since, next_index = _load_cursor(cursor)

    fed = _feed(store, ids, since - FEED_OVERLAP if since else None)
    if fed is not None:
        archived, newest, name = fed
        if newest and newest.tzinfo is None:
            newest = newest.replace(tzinfo=timezone.utc)
        if newest and (since is None or newest > since):
            since = newest
        return ArchivedSince(
            archived={k: v for k, v in archived.items() if k in set(ids)},
            datasets=ids,
            cursor=_dump_cursor(since, next_index),
            listed_from=name,
        )

    if next_index >= len(ids):
        next_index = 0
    batch = ids[next_index : next_index + batch_size]
    end = next_index + batch_size
    datastore = connectors[store, ingest_datastore.Connector]
    archived = {}
    for ds in batch:
        if found := datastore.list_archived_versions(ds).get(ds):
            archived[ds] = found
    return ArchivedSince(
        archived=archived,
        datasets=batch,
        cursor=_dump_cursor(since, end if end < len(ids) else 0),
        listed_from="connector listing",
    )

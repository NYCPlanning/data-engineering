"""The root set: the dataset versions in DigitalOcean's recipes bucket worth keeping, which the
DigitalOcean -> Azure migration copies (dcpy.gde.migrate_do_to_azure) instead of everything.

A dataset version is in the root set when
- a published product version used it: its `build_metadata.json`'s `recipe.inputs.datasets`
  (newer versions only) and its `source_data_versions.csv` (`schema_name`, `v`; most versions),
  unioned. Only inputs from the recipes store count: `edm.recipes.datasets`, the legacy
  `edm.recipes`, or no source at all. CSV rows carry no source, so a CSV row the version's
  build_metadata.json gives another source is left out.
- it was archived on or after `since` (see archived_versions), so recent work comes along, or
- it's the freshest (highest by version order) or latest (most recently archived) version of a
  dataset that has an ingest template, so new builds resolve `freshest` on Azure as they do on
  DigitalOcean.

The same set is the GC root for a later prune: a version outside it, older than a grace period,
is unreachable from anything published. Gathering (DigitalOcean listings and reads) is kept apart
from `compute`, which is pure.
"""

import csv
import io
import json
from collections import defaultdict
from collections.abc import Callable, Iterable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import date, datetime
from pathlib import Path

from dcpy.utils.logging import logger

# A recipe input's `source` that reads the recipes store. None: older recipes had no field.
RECIPES_SOURCES = {None, "", "edm.recipes.datasets", "edm.recipes"}
BUILD_METADATA = "build_metadata.json"
CONFIG_JSON = "config.json"
SOURCE_DATA_VERSIONS = "source_data_versions.csv"
LATEST = "latest"

# Products in DigitalOcean's publishing bucket with a publish/ folder, by their DigitalOcean
# prefix. Retired ones (migrate_do_to_azure.SKIPPED_PUBLISHING_PREFIXES) aren't here.
PRODUCTS = (
    "db-cbbr",
    "db-cdbg",
    "db-colp",
    "db-cpdb",
    "db-developments",
    "db-eddt",
    "db-facilities",
    "db-factfinder",
    "db-green-fast-track",
    "db-kpdb",
    "db-pluto",
    "db-template",
    "db-zoningtaxlots",
)


@dataclass(frozen=True)
class InputRef:
    dataset_id: str
    version: str
    source: str | None = None


@dataclass
class PublishedVersion:
    product: str  # DigitalOcean prefix, e.g. db-pluto
    version: str
    build_metadata: str | None = None  # file contents, when there is one
    source_data_versions: list[str] = field(
        default_factory=list
    )  # each file's contents

    @property
    def name(self) -> str:
        return f"{self.product}/{self.version}"


### Parsing
def parse_build_metadata(text: str) -> list[InputRef]:
    """`recipe.inputs.datasets[]`'s resolved ids and versions. Nothing for a file without them."""
    try:
        recipe = json.loads(text).get("recipe") or {}
    except (json.JSONDecodeError, AttributeError):
        return []
    datasets = (recipe.get("inputs") or {}).get("datasets") or []
    return [
        InputRef(d["id"], str(d["version"]), d.get("source"))
        for d in datasets
        if isinstance(d, dict) and d.get("id") and d.get("version")
    ]


_ID_COLUMNS = ("schema_name", "Schema")
_VERSION_COLUMNS = ("v",)


def parse_source_data_versions(text: str) -> list[InputRef]:
    """Rows of `source_data_versions.csv`: the id in `schema_name` (`Schema` in the oldest),
    the version in `v`. Its `dataset_name` is a display name, not an id."""
    rows = csv.DictReader(io.StringIO(text))
    found = []
    for row in rows:
        dataset_id = next((row[c] for c in _ID_COLUMNS if row.get(c)), None)
        version = next((row[c] for c in _VERSION_COLUMNS if row.get(c)), None)
        if dataset_id and version:
            found.append(InputRef(dataset_id.strip(), version.strip()))
    return found


def inputs(published: PublishedVersion) -> list[InputRef]:
    """A published version's recipe-store inputs, from both files, deduplicated."""
    from_metadata = (
        parse_build_metadata(published.build_metadata)
        if published.build_metadata
        else []
    )
    other_sources = {
        (r.dataset_id, r.version)
        for r in from_metadata
        if r.source not in RECIPES_SOURCES
    }
    found: dict[tuple[str, str], InputRef] = {}
    for ref in from_metadata:
        if ref.source in RECIPES_SOURCES:
            found.setdefault((ref.dataset_id, ref.version), ref)
    for text in published.source_data_versions:
        for ref in parse_source_data_versions(text):
            key = (ref.dataset_id, ref.version)
            if key not in other_sources:
                found.setdefault(key, ref)
    return list(found.values())


### The set
@dataclass
class RootSet:
    # (dataset id, version) -> why it's in: `<product>/<version>` (published with it),
    # `since <date>`, `freshest`, `latest`
    reasons: dict[tuple[str, str], set[str]] = field(default_factory=dict)
    # Published versions none of whose files name an input: copied as products all the same.
    untraceable: list[str] = field(default_factory=list)
    # Inputs a published version names that aren't archived (DigitalOcean's datasets/ lacks
    # them, e.g. library-era versions renamed or removed since): nothing to copy.
    unresolved: dict[tuple[str, str], set[str]] = field(default_factory=dict)
    # Datasets whose freshest/latest couldn't be told (mixed schemes, nothing eligible).
    undecidable: dict[str, str] = field(default_factory=dict)

    def add(self, dataset_id: str, version: str, reason: str) -> None:
        self.reasons.setdefault((dataset_id, version), set()).add(reason)

    @property
    def pairs(self) -> frozenset[tuple[str, str]]:
        return frozenset(self.reasons)

    @property
    def versions(self) -> dict[str, list[str]]:
        """{dataset id: its versions in the set}, sorted."""
        by_id: dict[str, list[str]] = defaultdict(list)
        for dataset_id, version in sorted(self.reasons):
            by_id[dataset_id].append(version)
        return dict(by_id)

    @property
    def published_pairs(self) -> frozenset[tuple[str, str]]:
        """Those a published version used (their reasons name `<product>/<version>`)."""
        return frozenset(
            k for k, why in self.reasons.items() if any("/" in r for r in why)
        )


Archived = dict[str, dict[str, datetime]]  # {dataset id: {version: archived at}}


def compute(
    published: Iterable[PublishedVersion],
    archived: Archived,
    *,
    since: date | None,
    templated: Iterable[str] = (),
    scheme_of: Callable[[str], str | None] = lambda _: None,
) -> RootSet:
    """The root set (see the module docstring), from what's published and what's archived.

    archived: every archived version on DigitalOcean, with its archive time.
    templated: dataset ids that have an ingest template (their freshest and latest are kept).
    scheme_of: a dataset id's declared version scheme, if any.
    """
    from dcpy.lifecycle import versions

    result = RootSet()
    for p in published:
        refs = inputs(p)
        if not refs:
            result.untraceable.append(p.name)
        for ref in refs:
            if ref.version in archived.get(ref.dataset_id, {}):
                result.add(ref.dataset_id, ref.version, p.name)
            else:
                result.unresolved.setdefault((ref.dataset_id, ref.version), set()).add(
                    p.name
                )
    if since is not None:
        for dataset_id, found in archived.items():
            for version, at in found.items():
                if at.date() >= since:
                    result.add(dataset_id, version, f"since {since.isoformat()}")
    for dataset_id in sorted(set(templated) & set(archived)):
        found = archived[dataset_id]
        try:
            e = versions.eligibility(
                found, key=dataset_id, archived=found, scheme=scheme_of(dataset_id)
            )
            result.add(dataset_id, e.freshest, "freshest")
            if e.latest:
                result.add(dataset_id, e.latest, "latest")
        except (LookupError, ValueError) as err:
            # Keep the most recently archived, whatever its scheme.
            result.undecidable[dataset_id] = str(err)
            result.add(dataset_id, max(found, key=lambda v: found[v]), "latest")
    result.untraceable.sort()
    return result


### Gathering, from DigitalOcean
def _list(client, bucket: str, prefix: str):
    for page in client.get_paginator("list_objects_v2").paginate(
        Bucket=bucket, Prefix=prefix
    ):
        yield from page.get("Contents", [])


def published_versions(
    client, bucket: str, products: Iterable[str] = PRODUCTS, workers: int = 16
) -> list[PublishedVersion]:
    """Every `<product>/publish/<version>/` folder (but `latest/`), with its
    build_metadata.json and every source_data_versions.csv in it (some sit in attachments/)."""
    found: dict[tuple[str, str], PublishedVersion] = {}
    reads: list[tuple[PublishedVersion, str, bool]] = []
    for product in products:
        prefix = f"{product}/publish/"
        for o in _list(client, bucket, prefix):
            parts = o["Key"][len(prefix) :].split("/")
            if len(parts) < 2 or not parts[0] or parts[0] == LATEST:
                continue
            p = found.setdefault(
                (product, parts[0]), PublishedVersion(product, parts[0])
            )
            name = parts[-1]
            if name == BUILD_METADATA and len(parts) == 2:
                reads.append((p, o["Key"], True))
            elif name == SOURCE_DATA_VERSIONS:
                reads.append((p, o["Key"], False))

    def read(key: str) -> str:
        body = client.get_object(Bucket=bucket, Key=key)["Body"].read()
        return body.decode("utf-8", errors="replace")

    with ThreadPoolExecutor(max_workers=workers) as pool:
        texts = list(pool.map(read, [key for _, key, _ in reads]))
    for (p, _, is_metadata), text in zip(reads, texts):
        if is_metadata:
            p.build_metadata = text
        else:
            p.source_data_versions.append(text)
    return [found[k] for k in sorted(found)]


def archived_versions(
    client, bucket: str, prefix: str = "datasets/", workers: int = 32
) -> Archived:
    """{dataset id: {version: archived at}} under `prefix`, but `latest/`.

    The archive date as dcpy.connectors.ingest_datastore's get_archive_date has it: the run
    timestamp in config.json, else config.json's (or the first file's) date-created metadata,
    else its LastModified. Not LastModified first: most of DigitalOcean's recipes were
    rewritten in place in October 2026. One GET per version, and a HEAD for those without a
    timestamp."""
    from dcpy.connectors.ingest_datastore import archive_timestamp_from_config
    from dcpy.utils import s3_metadata

    files: dict[tuple[str, str], dict[str, datetime]] = defaultdict(dict)
    for o in _list(client, bucket, prefix):
        parts = o["Key"][len(prefix) :].split("/")
        if len(parts) < 3 or not parts[0] or not parts[1] or parts[1] == LATEST:
            continue
        if parts[-1]:
            files[(parts[0], parts[1])]["/".join(parts[2:])] = o["LastModified"]

    def archived_at(folder: tuple[str, str]) -> datetime:
        found = files[folder]
        base = f"{prefix}{folder[0]}/{folder[1]}/"
        if CONFIG_JSON in found:
            try:
                body = client.get_object(Bucket=bucket, Key=base + CONFIG_JSON)
                config = json.loads(body["Body"].read())
                if timestamp := archive_timestamp_from_config(config):
                    return timestamp
            except (json.JSONDecodeError, AttributeError):
                pass
        name = CONFIG_JSON if CONFIG_JSON in found else sorted(found)[0]
        head = client.head_object(Bucket=bucket, Key=base + name)
        metadata = s3_metadata.for_read(head.get("Metadata"))
        if created := metadata.get(s3_metadata.DATE_CREATED):
            try:
                return datetime.fromisoformat(created)
            except ValueError:
                pass
        return found[name]

    folders = sorted(files)
    with ThreadPoolExecutor(max_workers=workers) as pool:
        dates = list(pool.map(archived_at, folders))
    archived: Archived = defaultdict(dict)
    for (dataset_id, version), at in zip(folders, dates):
        archived[dataset_id][version] = at
    return dict(archived)


def template_ids(templates_dir: Path) -> set[str]:
    return {p.stem for p in templates_dir.glob("*.yml")}


def gather(
    client,
    *,
    recipes_bucket: str,
    publishing_bucket: str,
    since: date | None,
    templates_dir: Path,
    products: Iterable[str] = PRODUCTS,
) -> tuple[RootSet, Archived]:
    """The root set from DigitalOcean (reads only), and what's archived there."""
    from dcpy.lifecycle import dataset_versions

    published = published_versions(client, publishing_bucket, products)
    archived = archived_versions(client, recipes_bucket)
    logger.info(
        f"Root set: {len(published)} published versions, "
        f"{sum(len(v) for v in archived.values())} archived dataset versions"
    )
    return (
        compute(
            published,
            archived,
            since=since,
            templated=template_ids(templates_dir),
            scheme_of=lambda d: dataset_versions.declared_scheme(d, templates_dir),
        ),
        archived,
    )

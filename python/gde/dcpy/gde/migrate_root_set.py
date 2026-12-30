"""The root set: the dataset versions in DigitalOcean's recipes bucket worth keeping, which the
DigitalOcean -> Azure migration copies (dcpy.gde.migrate_do_to_azure) instead of everything.

A dataset version is in the root set when
- a build used it. Every build record on DigitalOcean's publishing bucket counts: published
  versions (`<product>/publish/<version>/`), drafts (`<product>/draft/<version>/<revision>/`)
  and builds (`<product>/build/<build>/`, and `builds/<product>/<build>/`), so in-flight releases
  keep their inputs. A record's inputs are its `build_metadata.json`'s
  `recipe.inputs.datasets`, or, when it names none, its `source_data_versions.csv` rows
  (`schema_name`, `v`). Only inputs from the recipes store count: `edm.recipes.datasets`, the
  legacy `edm.recipes`, or no source at all.
- a current product recipe (`products/*/recipe.yml`) pins it: an input from the recipes store with
  a literal version (not `freshest`, `version_env_var` or a template), so a pin no build has
  used yet is copied too.
- it's the latest archived version of its dataset (by archive date, see archived_versions),
  templated or not, so the next build finds what it would have found on DigitalOcean.

Inputs read straight from the raw store (`source: edm.recipes.raw_datasets`, CSCL's) name a raw
folder, `raw/<id>/<timestamp>/`, not a processed version. They're kept apart, in `RootSet.raw`:
those a build record's build_metadata.json names, and those a current product recipe pins
(directly or through `dataset_defaults`), so a pinned version is copied before any build has
used it.

The same set is the GC root for a later prune: a version outside it, older than a grace period,
was used by no build and isn't any dataset's latest. Gathering (DigitalOcean listings and reads)
is kept apart from `compute`, which is pure.
"""

import csv
import io
import json
from collections import defaultdict
from collections.abc import Iterable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Literal

import yaml

from dcpy import configuration
from dcpy.utils.logging import logger

# A recipe input's `source` that reads the recipes store. None: older recipes had no field.
RECIPES_SOURCES = {None, "", "edm.recipes.datasets", "edm.recipes"}
# A recipe input's `source` that reads the raw store: its version is a raw timestamp folder.
RAW_SOURCES = {"edm.recipes.raw_datasets"}
RECIPE_FILE = "recipe.yml"
BUILD_METADATA = "build_metadata.json"
CONFIG_JSON = "config.json"
SOURCE_DATA_VERSIONS = "source_data_versions.csv"
LATEST = "latest"
# The reason a dataset's latest archived version is in the set.
LATEST_REASON = "latest"

# Products in DigitalOcean's publishing bucket with a publish/ folder, by their DigitalOcean
# prefix: the products copied. Retired ones (migrate_do_to_azure.SKIPPED_PUBLISHING_PREFIXES)
# aren't here.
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
# Prefixes whose published versions, drafts and builds are read for inputs: the products, and
# those that only draft or build (CSCL's in-flight releases among them).
INPUT_PREFIXES = (*PRODUCTS, "db-ceqr", "db-cscl", "db-lion", "lift")
# The newer builds layout: builds/<product>/<build>/.
BUILDS_PREFIX = "builds/"

RecordKind = Literal["publish", "draft", "build"]
# How many folder levels name a record, after `<prefix>/<kind>/`.
_RECORD_DEPTH: dict[str, int] = {"publish": 1, "draft": 2, "build": 1}


@dataclass(frozen=True)
class InputRef:
    dataset_id: str
    version: str
    source: str | None = None


@dataclass
class BuildRecord:
    folder: (
        str  # e.g. db-pluto/publish/26v3/, db-cscl/draft/26d/2/, db-cscl/build/main/
    )
    kind: RecordKind
    build_metadata: str | None = None  # the shallowest one's contents
    source_data_versions: list[str] = field(
        default_factory=list
    )  # each file's contents

    @property
    def name(self) -> str:
        return self.folder.rstrip("/")


# Where an archive date came from, best first.
DatedBy = Literal["config", "date_created", "last_modified"]


@dataclass(frozen=True)
class Archive:
    archived_at: datetime
    bytes: int
    dated_by: DatedBy = "config"


Archived = dict[str, dict[str, Archive]]  # {dataset id: {version: Archive}}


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


def inputs(record: BuildRecord) -> list[InputRef]:
    """A record's recipe-store inputs: build_metadata.json's, or, when it names none,
    source_data_versions.csv's. Deduplicated."""
    refs = parse_build_metadata(record.build_metadata) if record.build_metadata else []
    if refs:
        refs = [r for r in refs if r.source in RECIPES_SOURCES]
    else:
        refs = [
            r
            for text in record.source_data_versions
            for r in parse_source_data_versions(text)
        ]
    return _dedupe(refs)


def raw_inputs(record: BuildRecord) -> list[InputRef]:
    """A record's raw-store inputs, from build_metadata.json (source_data_versions.csv names no
    source). Deduplicated."""
    refs = parse_build_metadata(record.build_metadata) if record.build_metadata else []
    return _dedupe(r for r in refs if r.source in RAW_SOURCES)


def _recipe_inputs(recipe: dict) -> list[InputRef]:
    """A parsed recipe.yml's inputs with a literal version, a dataset's own `source` first, else
    `inputs.dataset_defaults.source`. Not `freshest`, `version_env_var` or templated ones."""
    recipe_inputs = recipe.get("inputs") or {}
    default = (recipe_inputs.get("dataset_defaults") or {}).get("source")
    return [
        InputRef(d["name"], str(d["version"]), d.get("source") or default)
        for d in recipe_inputs.get("datasets") or []
        if isinstance(d, dict)
        and d.get("name")
        and d.get("version")
        and not d.get("version_env_var")
        and str(d["version"]) != "freshest"
        and "{" not in str(d["version"])
    ]


def recipe_raw_inputs(recipe: dict) -> list[InputRef]:
    """A parsed recipe.yml's raw-store inputs with a pinned version. Deduplicated."""
    return _dedupe(r for r in _recipe_inputs(recipe) if r.source in RAW_SOURCES)


def recipe_pinned_inputs(recipe: dict) -> list[InputRef]:
    """A parsed recipe.yml's recipes-store inputs with a pinned version. Deduplicated."""
    return _dedupe(r for r in _recipe_inputs(recipe) if r.source in RECIPES_SOURCES)


def _dedupe(refs: Iterable[InputRef]) -> list[InputRef]:
    found: dict[tuple[str, str], InputRef] = {}
    for r in refs:
        found.setdefault((r.dataset_id, r.version), r)
    return list(found.values())


### The set
@dataclass
class RootSet:
    # (dataset id, version) -> why it's in: the folders of the records that used it, and
    # LATEST_REASON
    reasons: dict[tuple[str, str], set[str]] = field(default_factory=dict)
    # Published versions none of whose files name an input: copied as products all the same.
    untraceable: list[str] = field(default_factory=list)
    # Inputs a record names that aren't archived on DigitalOcean (e.g. library-era versions
    # renamed or removed since): nothing to copy. -> the records naming them.
    unresolved: dict[tuple[str, str], set[str]] = field(default_factory=dict)
    # (dataset id, raw timestamp folder) -> the records and recipes reading it from the raw
    # store. Copied as raw/ folders, besides those the processed versions came from.
    raw: dict[tuple[str, str], set[str]] = field(default_factory=dict)
    # Raw folders named above that aren't on DigitalOcean. Filled by whoever lists raw/.
    raw_unresolved: dict[tuple[str, str], set[str]] = field(default_factory=dict)

    def add(self, dataset_id: str, version: str, reason: str) -> None:
        self.reasons.setdefault((dataset_id, version), set()).add(reason)

    def add_raw(self, dataset_id: str, version: str, reason: str) -> None:
        self.raw.setdefault((dataset_id, version), set()).add(reason)

    @property
    def raw_pairs(self) -> frozenset[tuple[str, str]]:
        return frozenset(self.raw)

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

    def _used_by(self, match) -> frozenset[tuple[str, str]]:
        return frozenset(k for k, why in self.reasons.items() if any(map(match, why)))

    @property
    def build_used(self) -> frozenset[tuple[str, str]]:
        """Those some build record used."""
        return self._used_by(lambda r: r != LATEST_REASON and not _is_recipe(r))

    @property
    def published_pairs(self) -> frozenset[tuple[str, str]]:
        """Those a published version used."""
        return self._used_by(lambda r: "/publish/" in r)

    @property
    def latest_only(self) -> frozenset[tuple[str, str]]:
        """Latest or pinned versions no build used."""
        return self.pairs - self.build_used


def _is_recipe(reason: str) -> bool:
    return reason.rsplit("/", 1)[-1] == RECIPE_FILE


def latest_version(found: dict[str, Archive]) -> str:
    """The most recently archived version (ties: the highest name). A date from LastModified
    only counts when no version has a better one: DigitalOcean's October 2026 rewrite gave
    library-era versions without a config.json timestamp or date-created stamp a LastModified
    newer than every real archive date."""
    dated = {v: a for v, a in found.items() if a.dated_by != "last_modified"} or found
    return max(dated, key=lambda v: (_utc(dated[v].archived_at), v))


def _utc(at: datetime) -> datetime:
    return at if at.tzinfo else at.replace(tzinfo=timezone.utc)


def compute(
    records: Iterable[BuildRecord],
    archived: Archived,
    pinned_raw: Iterable[tuple[InputRef, str]] = (),
    pinned: Iterable[tuple[InputRef, str]] = (),
) -> RootSet:
    """The root set (see the module docstring), from the build records, what's archived, and
    the raw and recipes-store versions current recipes pin (each with the recipe naming it)."""
    result = RootSet()
    for ref, reason in pinned:
        if ref.version in archived.get(ref.dataset_id, {}):
            result.add(ref.dataset_id, ref.version, reason)
        else:
            result.unresolved.setdefault((ref.dataset_id, ref.version), set()).add(
                reason
            )
    for ref, reason in pinned_raw:
        result.add_raw(ref.dataset_id, ref.version, reason)
    for record in records:
        for ref in raw_inputs(record):
            result.add_raw(ref.dataset_id, ref.version, record.folder)
        refs = inputs(record)
        if not refs and record.kind == "publish":
            result.untraceable.append(record.name)
        for ref in refs:
            if ref.version in archived.get(ref.dataset_id, {}):
                result.add(ref.dataset_id, ref.version, record.folder)
            else:
                result.unresolved.setdefault((ref.dataset_id, ref.version), set()).add(
                    record.folder
                )
    for dataset_id, found in archived.items():
        if found:
            result.add(dataset_id, latest_version(found), LATEST_REASON)
    result.untraceable.sort()
    return result


### Gathering, from DigitalOcean
def _list(client, bucket: str, prefix: str):
    for page in client.get_paginator("list_objects_v2").paginate(
        Bucket=bucket, Prefix=prefix
    ):
        yield from page.get("Contents", [])


def _record_of(key: str, prefixes: set[str]) -> tuple[str, RecordKind] | None:
    """(record folder, kind) of a key in the publishing bucket, or None."""
    parts = key.split("/")
    if parts[0] + "/" == BUILDS_PREFIX:
        # builds/<product>/<build>/...
        if len(parts) >= 4 and parts[1] and parts[2]:
            return "/".join(parts[:3]) + "/", "build"
        return None
    if parts[0] not in prefixes or len(parts) < 3 or parts[1] not in _RECORD_DEPTH:
        return None
    kind: RecordKind = parts[1]  # type: ignore[assignment]
    depth = 2 + _RECORD_DEPTH[kind]
    folder = parts[2:depth]
    if len(parts) <= depth or not all(folder) or LATEST in folder:
        return None
    return "/".join(parts[:depth]) + "/", kind


def build_records(
    client, bucket: str, prefixes: Iterable[str] = INPUT_PREFIXES, workers: int = 16
) -> list[BuildRecord]:
    """Every publish, draft and build record under `prefixes` (and builds/), with its
    shallowest build_metadata.json and every source_data_versions.csv in it (some sit in
    attachments/ or a subfolder)."""
    prefixes = set(prefixes)
    found: dict[str, BuildRecord] = {}
    metadata: dict[str, str] = {}  # record folder -> its shallowest build_metadata.json
    csvs: list[tuple[str, str]] = []
    listed = [f"{p}/{kind}/" for p in sorted(prefixes) for kind in _RECORD_DEPTH]
    for prefix in [*listed, BUILDS_PREFIX]:
        for o in _list(client, bucket, prefix):
            located = _record_of(o["Key"], prefixes)
            if located is None:
                continue
            folder, kind = located
            found.setdefault(folder, BuildRecord(folder, kind))
            name = o["Key"].rsplit("/", 1)[-1]
            if name == BUILD_METADATA:
                current = metadata.get(folder)
                if current is None or current.count("/") > o["Key"].count("/"):
                    metadata[folder] = o["Key"]
            elif name == SOURCE_DATA_VERSIONS:
                csvs.append((folder, o["Key"]))

    def read(key: str) -> str:
        body = client.get_object(Bucket=bucket, Key=key)["Body"].read()
        return body.decode("utf-8", errors="replace")

    reads = [*metadata.items(), *csvs]
    with ThreadPoolExecutor(max_workers=workers) as pool:
        texts = list(pool.map(read, [key for _, key in reads]))
    for i, ((folder, _), text) in enumerate(zip(reads, texts)):
        if i < len(metadata):
            found[folder].build_metadata = text
        else:
            found[folder].source_data_versions.append(text)
    return [found[k] for k in sorted(found)]


def archived_versions(
    client, bucket: str, prefix: str = "datasets/", workers: int = 32
) -> Archived:
    """{dataset id: {version: Archive}} under `prefix`, but `latest/`: each version's size, and
    its archive date as dcpy.connectors.ingest_datastore's get_archive_date has it: the run
    timestamp in config.json, else config.json's (or the first file's) date-created metadata,
    else its LastModified. Not LastModified first: most of DigitalOcean's recipes were
    rewritten in place in October 2026. One GET per version, and a HEAD for those without a
    timestamp."""
    from dcpy.connectors.ingest_datastore import archive_timestamp_from_config
    from dcpy.utils import s3_metadata

    files: dict[tuple[str, str], dict[str, datetime]] = defaultdict(dict)
    sizes: dict[tuple[str, str], int] = defaultdict(int)
    for o in _list(client, bucket, prefix):
        parts = o["Key"][len(prefix) :].split("/")
        if len(parts) < 3 or not parts[0] or not parts[1] or parts[1] == LATEST:
            continue
        if parts[-1]:
            files[(parts[0], parts[1])]["/".join(parts[2:])] = o["LastModified"]
            sizes[(parts[0], parts[1])] += o["Size"]

    def archived_at(folder: tuple[str, str]) -> tuple[datetime, DatedBy]:
        found = files[folder]
        base = f"{prefix}{folder[0]}/{folder[1]}/"
        if CONFIG_JSON in found:
            try:
                body = client.get_object(Bucket=bucket, Key=base + CONFIG_JSON)
                config = json.loads(body["Body"].read())
                if timestamp := archive_timestamp_from_config(config):
                    return timestamp, "config"
            except (json.JSONDecodeError, AttributeError):
                pass
        name = CONFIG_JSON if CONFIG_JSON in found else sorted(found)[0]
        head = client.head_object(Bucket=bucket, Key=base + name)
        metadata = s3_metadata.for_read(head.get("Metadata"))
        if created := metadata.get(s3_metadata.DATE_CREATED):
            try:
                return datetime.fromisoformat(created), "date_created"
            except ValueError:
                pass
        return found[name], "last_modified"

    folders = sorted(files)
    with ThreadPoolExecutor(max_workers=workers) as pool:
        dates = list(pool.map(archived_at, folders))
    archived: Archived = defaultdict(dict)
    for (dataset_id, version), (at, dated_by) in zip(folders, dates):
        archived[dataset_id][version] = Archive(
            at, sizes[(dataset_id, version)], dated_by
        )
    return dict(archived)


def pinned_raw_inputs(products_dir: Path) -> list[tuple[InputRef, str]]:
    """The raw versions `products_dir/*/recipe.yml` pin, each with its recipe's path relative to
    `products_dir`. A recipe that isn't plain YAML is skipped with a warning."""
    return _pinned(products_dir, recipe_raw_inputs)


def pinned_inputs(products_dir: Path) -> list[tuple[InputRef, str]]:
    """The recipes-store versions `products_dir/*/recipe.yml` pin, as pinned_raw_inputs."""
    return _pinned(products_dir, recipe_pinned_inputs)


def _pinned(products_dir: Path, read) -> list[tuple[InputRef, str]]:
    found = []
    for path in sorted(products_dir.glob(f"*/{RECIPE_FILE}")):
        name = str(path.relative_to(products_dir))
        try:
            recipe = yaml.safe_load(path.read_text())
        except yaml.YAMLError as e:
            logger.warning(f"Skipping {name}, not plain YAML: {e}")
            continue
        if isinstance(recipe, dict):
            found += [(ref, name) for ref in read(recipe)]
    return found


def gather(
    client,
    *,
    recipes_bucket: str,
    publishing_bucket: str,
    prefixes: Iterable[str] = INPUT_PREFIXES,
    products_dir: Path | None = None,
) -> tuple[RootSet, Archived]:
    """The root set from DigitalOcean (reads only), and what's archived there. `products_dir`
    (configuration.PRODUCTS_DIR unless given) holds the recipes whose pins count."""
    records = build_records(client, publishing_bucket, prefixes)
    archived = archived_versions(client, recipes_bucket)
    products_dir = products_dir or configuration.PRODUCTS_DIR
    pinned_raw = pinned_raw_inputs(products_dir)
    pinned = pinned_inputs(products_dir)
    logger.info(
        f"Root set: {len(records)} build records, "
        f"{sum(len(v) for v in archived.values())} archived dataset versions, "
        f"{len(pinned_raw)} raw and {len(pinned)} recipes-store versions pinned in recipes"
    )
    return compute(records, archived, pinned_raw, pinned), archived

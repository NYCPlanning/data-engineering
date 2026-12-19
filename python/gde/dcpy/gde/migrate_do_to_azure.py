"""Copy data from DigitalOcean Spaces into Azure Blob, through the versitygw S3 gateway, remapping
the layout on the way. See "Migrating data from DigitalOcean" in apps/docker/README.md. Temporary:
deleted after the cutover.

Two ways in: the CLI (`python -m dcpy.gde migrate-do-to-azure copy`), and Dagster's migration
assets (apps/dagster/migration.py), which plan into a Postgres manifest and copy from it, one
product or dataset per partition (dcpy.gde.migrate_runs; the root set is
dcpy.gde.migrate_root_set).

Dry run by default: lists both ends and prints what would be copied. `--execute` copies.

Rerun it to keep Azure current. Version folders never change once written, so one whose marker
(config.json; see Folder) is at the destination is skipped whole, and the marker is copied
last, so an interrupted folder has none and is redone. No `latest/` folder is ever copied, in
any area: Azure has none, latest is computed from archive dates. Presence comes from the version
catalog when DCPY_CATALOG_PG_URL answers, otherwise from listing the destination; the plan is the
same either way.

Source (DigitalOcean): AWS_S3_ENDPOINT, AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY.
Destination (gateway): AZ_S3_ENDPOINT, AZ_S3_ACCESS_KEY_ID, AZ_S3_SECRET_ACCESS_KEY,
and AZ_S3_CA_BUNDLE for a gateway certificate from a private CA.
"""

import fnmatch
import os
import re
import threading
import time
from collections import Counter, defaultdict
from collections.abc import Callable, Iterable, Iterator
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, as_completed, wait
from dataclasses import dataclass, field
from datetime import date, datetime
from pathlib import Path
from typing import Literal
from zoneinfo import ZoneInfo

import typer
import yaml
from boto3.s3.transfer import TransferConfig
from botocore.exceptions import ClientError

from dcpy import configuration
from dcpy.gde.registrations import DEFAULT_PUBLISHING_BUCKET, DEFAULT_RECIPES_BUCKET
from dcpy.utils import s3, s3_metadata
from dcpy.utils.logging import logger


def default_templates_dir() -> Path:
    """TEMPLATE_DIR when it's a directory (it's relative to the working directory unless set),
    else the checkout's ingest_templates/."""
    configured = Path(configuration.INGEST_DEF_DIR)
    if configured.is_dir():
        return configured
    return configuration.PROJECT_ROOT_PATH / "ingest_templates"


DEFAULT_TEMPLATES_DIR = default_templates_dir()

# Stamped on every copied object: the DigitalOcean ETag, so a later `--verify` can tell the
# copy matches its source (gateway ETags aren't MD5s, and multipart ETags never are).
SOURCE_ETAG = "source_etag"

DEFAULT_RECIPES_ROOT_FOLDER = "ingest"

AreaName = Literal["datasets", "raw", "private", "inbox", "recipes_inbox", "publishing"]
ALL_AREAS: tuple[AreaName, ...] = (
    "datasets",
    "raw",
    "private",
    "inbox",
    "recipes_inbox",
    "publishing",
)


@dataclass(frozen=True)
class Buckets:
    """DigitalOcean's buckets (the source) keep their edm-* names; Azure's (the destination)
    are the gateway's `recipes` and `products`. Azure has no private bucket."""

    source_recipes: str = "edm-recipes"
    source_private: str = "edm-private"
    source_publishing: str = "edm-publishing"
    dest_recipes: str = DEFAULT_RECIPES_BUCKET
    dest_publishing: str = DEFAULT_PUBLISHING_BUCKET


@dataclass(frozen=True)
class Area:
    """One row of the mapping: everything under `source_bucket/source_prefix` goes to
    `dest_bucket/dest_prefix` with the rest of the key unchanged.

    kind:
      versioned  <id>/<version>/...; filters by id, --versions-since
      inbox      files read by ingest templates with an `inbox` source
      plain      <id>/...; filters by id (the product, for publishing). Publishing's keys are
                 remapped to the new layout, see publishing_key.
    """

    name: AreaName
    source_bucket: str
    source_prefix: str
    dest_bucket: str
    dest_prefix: str
    kind: Literal["versioned", "inbox", "plain"]
    # Keys under these prefixes belong to another area.
    exclude_prefixes: tuple[str, ...] = ()


# The inbox on Azure: inbox files, and edm.private's <id>/<version>/ folders
# (dcpy.gde.registrations.private_root_folder). Inbox templates' keys are relative to it.
INBOX_FOLDER = "inbox/"

# Inbox folders that change name on the way: DigitalOcean's -> Azure's. Azure has no db-* names.
INBOX_RENAMES = {"db-zap/": "zap/"}


def inbox_key_to_azure(key: str) -> str:
    """A DigitalOcean inbox key (relative to its area's source prefix) as Azure's inbox has it."""
    for do, azure in INBOX_RENAMES.items():
        if key.startswith(do):
            return azure + key[len(do) :]
    return key


def inbox_key_from_azure(key: str) -> str:
    """An inbox key as templates name it (Azure's), as DigitalOcean has it."""
    for do, azure in INBOX_RENAMES.items():
        if key.startswith(azure):
            return do + key[len(azure) :]
    return key


def publishing_folder_to_azure(key: str) -> str:
    """A publishing key outside the layout, with its first folder renamed as a product's is
    (DIGITALOCEAN_PRODUCT_PREFIXES), or without its `db-` prefix: `db-gru-qaqc/x` ->
    `gru-qaqc/x`. Azure has no db-* names."""
    from dcpy.lifecycle.stores.models import DIGITALOCEAN_PRODUCT_PREFIXES

    first, sep, rest = key.partition("/")
    renamed = DIGITALOCEAN_PRODUCT_PREFIXES.get(first) or first.removeprefix("db-")
    return f"{renamed}{sep}{rest}" if renamed else key


def _folder(root: str) -> str:
    root = root.strip().strip("/")
    return f"{root}/" if root else ""


def mapping(buckets: Buckets, recipes_root_folder: str) -> dict[AreaName, Area]:
    """The DigitalOcean -> Azure layout. Change it here."""
    ingest = _folder(recipes_root_folder)
    rows = [
        # edm-recipes/datasets/<id>/<version>/  ->  recipes/ingest/datasets/<id>/<version>/
        Area("datasets", buckets.source_recipes, "datasets/",
             buckets.dest_recipes, f"{ingest}datasets/", "versioned"),
        # edm-recipes/raw/<id>/<timestamp>/  ->  recipes/ingest/raw/<id>/<timestamp>/
        Area("raw", buckets.source_recipes, "raw/",
             buckets.dest_recipes, f"{ingest}raw/", "versioned"),
        # edm-private/datasets/<id>/<version>/  ->  recipes/inbox/<id>/<version>/: files
        # other teams hand over, which builds read as they are (edm.private)
        Area("private", buckets.source_private, "datasets/",
             buckets.dest_recipes, INBOX_FOLDER, "versioned"),
        # edm-private/<key>  ->  recipes/inbox/<key>, for keys an inbox template reads
        Area("inbox", buckets.source_private, "",
             buckets.dest_recipes, INBOX_FOLDER, "inbox", exclude_prefixes=("datasets/",)),
        # edm-recipes/inbox/<key>  ->  recipes/inbox/<key>
        Area("recipes_inbox", buckets.source_recipes, "inbox/",
             buckets.dest_recipes, INBOX_FOLDER, "inbox"),
        # edm-publishing/<product>/publish|draft/...  ->  products/, in the new layout
        # (publishing_key); build/ and plan/ aren't copied; anything else is copied with its
        # first folder renamed (publishing_folder_to_azure).
        Area("publishing", buckets.source_publishing, "",
             buckets.dest_publishing, "", "plain"),
    ]  # fmt: skip
    return {row.name: row for row in rows}


def dest_key(area: Area, source_key: str) -> str:
    if not source_key.startswith(area.source_prefix):
        raise ValueError(f"{source_key} is not under {area.source_prefix!r}")
    rest = source_key[len(area.source_prefix) :]
    if area.kind == "plain":
        kind, mapped = publishing_key(rest)
        if kind == "layout" and mapped is not None:
            rest = mapped
        elif kind == "other":
            rest = publishing_folder_to_azure(rest)
    elif area.kind == "inbox":
        rest = inbox_key_to_azure(rest)
    return area.dest_prefix + rest


PublishingKind = Literal["layout", "skip", "other"]

# Retired products' publishing folders, not copied.
SKIPPED_PUBLISHING_PREFIXES = ("db-checkbook", "db-community-profiles")


def publishing_key(key: str) -> tuple[PublishingKind, str | None]:
    """How a DigitalOcean publishing key is copied, and where it goes.

      layout  `<product>/publish/<version>/...` and `<product>/draft/<version>/<revision>/...`:
              mapped by dcpy.lifecycle.stores.models.migrate_digitalocean_key
      skip    `<product>/build/...`, `<product>/plan/...` (disposable), `latest/` folders and
              SKIPPED_PUBLISHING_PREFIXES
      other   anything else: copied with its first folder renamed
              (publishing_folder_to_azure), listed in the dry run

    Classified before mapping, so a key the mapper doesn't know is `other`, never an error.
    Works on folder prefixes too (`pluto/publish/25v1/`)."""
    from dcpy.lifecycle.stores.models import migrate_digitalocean_key

    parts = key.split("/")
    if parts[0] in SKIPPED_PUBLISHING_PREFIXES and len(parts) > 1:
        return "skip", None
    if LATEST in parts[:-1]:
        return "skip", None
    if len(parts) >= 2 and parts[0] and parts[1] in ("build", "plan"):
        return "skip", None
    folder_parts = {"publish": 4, "draft": 5}.get(parts[1]) if len(parts) >= 2 else None
    if folder_parts and len(parts) >= folder_parts and all(parts[: folder_parts - 1]):
        try:
            mapped = migrate_digitalocean_key(key)
        except ValueError:
            return "other", None
        if mapped is not None:
            return "layout", mapped
    return "other", None


def outside_layout_prefix(key: str) -> str:
    """The folder a publishing key outside the layout is reported under: its first two levels."""
    parts = key.split("/")
    return "/".join(parts[:2]) + ("/" if len(parts) > 2 else "")


def recipes_root_folder_from_env() -> str:
    """Matches the az.* connectors: AZ_RECIPES_BUCKET_ROOT_FOLDER, then
    RECIPES_BUCKET_ROOT_FOLDER. Empty or unset means `ingest`: DigitalOcean's own env leaves
    them empty, and the Azure layout never uses the bucket root."""
    return (
        os.environ.get("AZ_RECIPES_BUCKET_ROOT_FOLDER")
        or os.environ.get("RECIPES_BUCKET_ROOT_FOLDER")
        or DEFAULT_RECIPES_ROOT_FOLDER
    )


# --- inbox files: what ingest templates read -------------------------------------------------


@dataclass(frozen=True)
class InboxSource:
    """A template's `inbox` source. `key_template` is relative to the inbox (as templates name
    it), or, from area_sources, the key in an area's source bucket."""

    template_id: str
    key_template: str

    @property
    def static_prefix(self) -> str:
        return self.key_template.split("{{")[0]

    def matches(self, key: str) -> bool:
        parts = re.split(r"\{\{.*?\}\}", self.key_template)
        return re.fullmatch(".+?".join(re.escape(p) for p in parts), key) is not None


_INBOX_SOURCE = re.compile(r"type:\s*inbox\s*\n\s*key:\s*(?P<key>.+)")


def _walk_inbox_sources(node, found: list[str]) -> None:
    if isinstance(node, dict):
        if node.get("type") == "inbox" and "key" in node:
            found.append(str(node["key"]))
        for value in node.values():
            _walk_inbox_sources(value, found)
    elif isinstance(node, list):
        for value in node:
            _walk_inbox_sources(value, found)


def inbox_sources(templates_dir: Path) -> list[InboxSource]:
    """Every `inbox` source in the ingest templates. Templates that aren't valid YAML before
    jinja rendering are read with a regex instead."""
    sources = []
    for path in sorted(templates_dir.glob("*.yml")):
        text = path.read_text()
        found: list[str] = []
        try:
            _walk_inbox_sources(yaml.safe_load(text), found)
        except yaml.YAMLError:
            found = [
                m["key"].strip().strip("'\"") for m in _INBOX_SOURCE.finditer(text)
            ]
        sources += [InboxSource(path.stem, key) for key in found]
    return sources


def area_sources(area: Area, sources: list[InboxSource]) -> list[InboxSource]:
    """The templates that read an inbox area's files, with keys as the area's source bucket
    has them: under its source prefix, with DigitalOcean's folder names (INBOX_RENAMES)."""
    return [
        InboxSource(
            s.template_id, area.source_prefix + inbox_key_from_azure(s.key_template)
        )
        for s in sources
    ]


# --- selection -------------------------------------------------------------------------------


@dataclass
class Selection:
    areas: tuple[AreaName, ...] = ALL_AREAS
    # Globs on the dataset id (template id for inbox areas, product for publishing).
    datasets: tuple[str, ...] = ()
    versions_since: date | None = None
    include_unmatched_inbox: bool = False
    # Versioned areas: only these (id, version folder) pairs, when set (the root set's
    # versions, and the raw folders they came from).
    folders: frozenset[tuple[str, str]] | None = None
    # Publishing: only `<product>/publish/<version>/` folders; drafts and keys outside the
    # layout are left out (and counted), and only `<product>/publish/` is listed.
    publish_only: bool = False
    # Only objects in these folders (source folder prefixes, as Folder.source_prefix) or with
    # these keys, when set: a manifest's rows.
    only: frozenset[str] | None = None

    def keeps(self, area: "Area", key: str) -> bool:
        if self.only is None:
            return True
        found = _folder_of(area, key)
        return key in self.only or (found is not None and found[0] in self.only)

    def wants(self, dataset_id: str) -> bool:
        return not self.datasets or any(
            fnmatch.fnmatchcase(dataset_id, p) for p in self.datasets
        )

    @property
    def literal_datasets(self) -> bool:
        return bool(self.datasets) and not any(
            set(p) & set("*?[") for p in self.datasets
        )


def read_datasets_file(path: Path) -> list[str]:
    """One id or glob per line; blank lines and # comments are ignored."""
    lines = (line.split("#")[0].strip() for line in path.read_text().splitlines())
    return [line for line in lines if line]


@dataclass(frozen=True)
class SourceObject:
    area: AreaName
    key: str
    size: int
    etag: str
    last_modified: datetime
    dataset_id: str
    version: str = ""


ItemStatus = Literal["copy", "present", "conflict", "unverified"]


def _list(client, bucket: str, prefix: str) -> Iterator[dict]:
    paginator = client.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        yield from page.get("Contents", [])


def _etag(raw: str | None) -> str:
    return (raw or "").strip('"')


def _top_level(client, area: Area) -> list[str]:
    """The area's folders one level down, minus excluded ones (edm-private's datasets/), so
    listing them skips what belongs to another area. Objects right at the top come back as
    their own keys, which list as themselves."""
    response = client.list_objects_v2(
        Bucket=area.source_bucket, Prefix=area.source_prefix, Delimiter="/"
    )
    if response.get("IsTruncated"):
        return [area.source_prefix]
    found = [p["Prefix"] for p in response.get("CommonPrefixes", [])]
    found += [o["Key"] for o in response.get("Contents", [])]
    return sorted(
        p for p in found if not any(p.startswith(x) for x in area.exclude_prefixes)
    )


def _id_and_version(area: Area, key: str) -> tuple[str, str]:
    parts = key[len(area.source_prefix) :].split("/")
    dataset_id = parts[0] if len(parts) > 1 else ""
    version = parts[1] if area.kind == "versioned" and len(parts) > 2 else ""
    return dataset_id, version


LATEST = "latest"


def in_latest_folder(area: Area, key: str) -> bool:
    """A key under a `latest/` folder: DigitalOcean's pointer copies (`<id>/latest/` in
    datasets and private, `<product>/publish/latest/` and `<product>/draft/latest/` in
    publishing). Never copied: Azure has no pointer folders."""
    return LATEST in key[len(area.source_prefix) :].split("/")[:-1]


@dataclass
class Unmatched:
    """Objects under an inbox area's prefix that no template reads."""

    count: int = 0
    size: int = 0
    sample: list[str] = field(default_factory=list)


def list_area(
    client,
    area: Area,
    selection: Selection,
    sources: list[InboxSource],
    unmatched: Unmatched | None = None,
) -> Iterator[SourceObject]:
    def obj(o: dict, dataset_id: str, version: str = "") -> SourceObject:
        return SourceObject(
            area=area.name,
            key=o["Key"],
            size=o["Size"],
            etag=_etag(o.get("ETag")),
            last_modified=o["LastModified"],
            dataset_id=dataset_id,
            version=version,
        )

    def excluded(key: str) -> bool:
        return (
            key.endswith("/")
            or any(key.startswith(p) for p in area.exclude_prefixes)
            or in_latest_folder(area, key)
        )

    if area.kind == "inbox":
        templates = area_sources(area, sources)
        everything = selection.include_unmatched_inbox and not selection.datasets
        if everything or unmatched is not None and not selection.datasets:
            prefixes = _top_level(client, area)
        else:
            prefixes = sorted(
                {s.static_prefix for s in templates if selection.wants(s.template_id)}
            )
            # One prefix inside another would list the same objects twice.
            prefixes = [
                p
                for p in prefixes
                if not any(p != q and p.startswith(q) for q in prefixes)
            ]
        for prefix in prefixes:
            for o in _list(client, area.source_bucket, prefix):
                if excluded(o["Key"]):
                    continue
                readers = [s.template_id for s in templates if s.matches(o["Key"])]
                wanted = [t for t in readers if selection.wants(t)]
                if wanted:
                    yield obj(o, wanted[0])
                elif not readers:
                    if everything:
                        yield obj(o, "")
                    elif unmatched is not None:
                        unmatched.count += 1
                        unmatched.size += o["Size"]
                        if len(unmatched.sample) < 10:
                            unmatched.sample.append(o["Key"])
        return

    if selection.literal_datasets:
        sub = "publish/" if area.kind == "plain" and selection.publish_only else ""
        prefixes = [
            f"{area.source_prefix}{d}/{sub}" for d in sorted(set(selection.datasets))
        ]
    else:
        prefixes = [area.source_prefix]
    for prefix in prefixes:
        for o in _list(client, area.source_bucket, prefix):
            if excluded(o["Key"]):
                continue
            dataset_id, version = _id_and_version(area, o["Key"])
            if dataset_id and selection.wants(dataset_id):
                yield obj(o, dataset_id, version)


def filter_versions(
    client, area: Area, objects: list[SourceObject], selection: Selection, workers: int
) -> list[SourceObject]:
    """--versions-since: version folders with an object written on or after that date
    (DigitalOcean's LastModified). `selection.folders`: only those (id, version) folders."""
    if area.kind != "versioned" or not (
        selection.versions_since or selection.folders is not None
    ):
        return objects
    by_version: dict[tuple[str, str], list[SourceObject]] = defaultdict(list)
    for o in objects:
        by_version[(o.dataset_id, o.version)].append(o)

    keep = {k for k in by_version if k[1]}
    if selection.folders is not None:
        keep &= selection.folders
    if selection.versions_since:
        since = selection.versions_since
        keep = {
            k
            for k in keep
            if max(o.last_modified for o in by_version[k]).date() >= since
        }
    return [o for k in sorted(keep) for o in by_version[k]]


# --- planning --------------------------------------------------------------------------------

CONFIG_JSON = "config.json"
# The file copied last in a publishing folder, the first of these it has (else its last key).
PUBLISHING_MARKERS = ("build_metadata.json", "version.txt")

FolderKind = Literal["version", "publish"]
FolderStatus = Literal["present", "copy", "conflict"]


@dataclass(eq=False)
class Folder:
    """Files copied as a unit, with one of them, the marker, copied last: after every other file
    in the folder is at the destination. So a marker at the destination means a complete
    folder, and an interrupted copy leaves none, which the next run redoes.

    kind:
      version  <id>/<version>/ in datasets, raw, private, with a config.json (the marker).
               Never changes once written: present at the destination means skipped whole.
      publish  <product>/publish/<version>/ and <product>/draft/<version>/<revision>/. Same.

    status:
      present   at the destination, same as DigitalOcean: skipped
      copy      missing or incomplete at the destination
      conflict  at the destination but different (never overwritten), or incomplete with a
                file that differs (marker held back)
    """

    area: AreaName
    dataset_id: str
    source_prefix: str
    dest_prefix: str
    kind: FolderKind
    marker: str  # source key
    items: list["Item"] = field(default_factory=list, repr=False)
    status: FolderStatus = "copy"
    reason: str = ""
    # The marker was found at the destination.
    complete: bool = False
    # Set by execute: everything copied, marker last.
    done: bool = False

    @property
    def marker_item(self) -> "Item":
        return next(i for i in self.items if i.source.key == self.marker)

    def set_items(self, status: ItemStatus) -> None:
        for i in self.items:
            i.status = status


@dataclass(eq=False)
class Item:
    source: SourceObject
    dest_bucket: str
    dest_key: str
    status: ItemStatus = "copy"
    folder: Folder | None = field(default=None, repr=False)

    @property
    def is_marker(self) -> bool:
        return self.folder is not None and self.folder.marker == self.source.key


@dataclass
class Plan:
    items: list[Item] = field(default_factory=list)
    folders: list[Folder] = field(default_factory=list)
    # area -> how destination folders were found: "catalog" or "listing"
    presence: dict[str, str] = field(default_factory=dict)
    # Publishing: build/ and plan/ objects left out, and the keys outside the layout (copied
    # unchanged) by prefix: (count, bytes).
    publishing_skipped: int = 0
    # publish_only: draft objects and keys outside the layout left out.
    publishing_not_published: int = 0
    # SKIPPED_PUBLISHING_PREFIXES left out, by prefix: (count, bytes).
    publishing_retired: dict[str, tuple[int, int]] = field(default_factory=dict)
    publishing_other: dict[str, tuple[int, int]] = field(default_factory=dict)


def _folder_of(area: Area, key: str) -> tuple[str, FolderKind] | None:
    parts = key[len(area.source_prefix) :].split("/")
    if area.kind == "versioned":
        if len(parts) < 3 or not parts[0] or not parts[1]:
            return None
        return f"{area.source_prefix}{parts[0]}/{parts[1]}/", "version"
    if area.kind == "plain":
        if len(parts) >= 4 and parts[1] == "publish":
            return f"{area.source_prefix}{'/'.join(parts[:3])}/", "publish"
        if len(parts) >= 5 and parts[1] == "draft":
            return f"{area.source_prefix}{'/'.join(parts[:4])}/", "publish"
    return None


def _marker(prefix: str, kind: FolderKind, keys: set[str]) -> str | None:
    if kind == "version":
        return prefix + CONFIG_JSON if prefix + CONFIG_JSON in keys else None
    for name in PUBLISHING_MARKERS:
        if prefix + name in keys:
            return prefix + name
    return max(keys)


def group_folders(area: Area, items: list[Item]) -> tuple[list[Folder], list[Item]]:
    """(folders, loose items). A version folder without a config.json at DigitalOcean (some
    library-era ones, and every private one) has no marker: its files are compared one by one,
    key and size. Zero-byte `folder/` placeholders are never listed."""
    grouped: dict[tuple[str, FolderKind], list[Item]] = defaultdict(list)
    loose: list[Item] = []
    for i in items:
        found = _folder_of(area, i.source.key)
        if found is None:
            loose.append(i)
        else:
            grouped[found].append(i)
    folders = []
    for (prefix, kind), members in grouped.items():
        marker = _marker(prefix, kind, {i.source.key for i in members})
        if marker is None:
            loose += members
            continue
        folder = Folder(
            area=area.name,
            dataset_id=members[0].source.dataset_id,
            source_prefix=prefix,
            dest_prefix=dest_key(area, prefix),
            kind=kind,
            marker=marker,
            items=members,
        )
        for i in members:
            i.folder = folder
        folders.append(folder)
    return folders, loose


def _dest_index(
    client, bucket: str, prefixes: Iterable[str], workers: int
) -> dict[str, int]:
    def listing(prefix: str) -> dict[str, int]:
        return {o["Key"]: o["Size"] for o in _list(client, bucket, prefix)}

    index: dict[str, int] = {}
    with ThreadPoolExecutor(max_workers=workers) as pool:
        for part in pool.map(listing, sorted(set(prefixes))):
            index.update(part)
    return index


def _common_prefix(keys: list[str]) -> str:
    prefix = os.path.commonprefix(keys)
    return prefix[: prefix.rfind("/") + 1]


def _head(client, bucket: str, key: str) -> dict | None:
    try:
        return client.head_object(Bucket=bucket, Key=key)
    except ClientError as e:
        if e.response["Error"]["Code"] in s3.MISSING_OBJECT_CODES:
            return None
        raise


def _heads(
    client, bucket: str, keys: list[str], workers: int
) -> dict[str, dict | None]:
    if not keys:
        return {}
    with ThreadPoolExecutor(max_workers=workers) as pool:
        return dict(zip(keys, pool.map(lambda k: _head(client, bucket, k), keys)))


def _stored_etag(head: dict) -> str | None:
    return s3_metadata.for_read(head.get("Metadata")).get(SOURCE_ETAG)


def _read(client, bucket: str, key: str) -> bytes:
    return client.get_object(Bucket=bucket, Key=key)["Body"].read()


# --- the version catalog ---------------------------------------------------------------------


def catalog_covers(area: Area) -> bool:
    """The catalog has processed dataset versions (`ingest` domain), not raw, private or the
    rest."""
    return area.name == "datasets"


def load_catalog(dest_bucket: str, dest_prefixes: Iterable[str]) -> dict | None:
    """The catalog's version rows under these destination folders, by location
    (`s3://<bucket>/<prefix><id>/<version>/`). None, so the destination is listed instead, when
    DCPY_CATALOG_PG_URL isn't set or the catalog doesn't answer."""
    try:
        from dcpy.services import catalog
        from dcpy.services.catalog import ingest_versions
    except ImportError as e:
        logger.info(f"Version catalog unavailable ({e}); listing the destination.")
        return None
    if not catalog.is_configured():
        logger.info(
            f"{catalog.CATALOG_PG_URL_ENV_VAR} not set; listing the destination."
        )
        return None
    try:
        rows = catalog.query(ingest_versions.DOMAIN)
    except Exception as e:
        logger.warning(f"Version catalog unreachable ({e}); listing the destination.")
        return None
    roots = tuple(f"s3://{dest_bucket}/{p}" for p in dest_prefixes)
    found = {r.location: r for r in rows if r.location and r.location.startswith(roots)}
    logger.info(f"Version catalog: {len(found)} version(s) under {', '.join(roots)}")
    return found


# --- per area --------------------------------------------------------------------------------


def _plan_incomplete(folder: Folder, index: dict[str, int], overwrite: bool) -> None:
    """No marker at the destination: resume file by file, marker last."""
    for i in folder.items:
        if i.is_marker or i.dest_key not in index:
            i.status = "copy"
        elif index[i.dest_key] == i.source.size:
            i.status = "present"
        else:
            i.status = "copy" if overwrite else "conflict"
    held = any(i.status == "conflict" for i in folder.items)
    folder.status = "conflict" if held else "copy"
    if held:
        # Writing the marker would vouch for a folder with a file that differs.
        folder.marker_item.status = "conflict"
        folder.reason = "incomplete at destination, and a file there differs"
    elif any(i.status == "present" for i in folder.items):
        folder.reason = "incomplete at destination, resuming"


def _plan_loose(
    dest, area: Area, loose: list[Item], index: dict[str, int], overwrite: bool, workers
) -> None:
    """Files outside folders. Inbox and publishing ones can change at DigitalOcean, so present
    means same size and the destination's stamped source ETag is DigitalOcean's (a HEAD each);
    a stamped ETag that's different means DigitalOcean changed it since: copied again. Without
    a stamp it was written some other way: a conflict. Elsewhere (version folders with no
    config.json: library-era ones, private), same key and size is present, as before."""
    strict = area.kind in ("inbox", "plain")
    heads = (
        _heads(dest, area.dest_bucket, [i.dest_key for i in loose if i.dest_key in index], workers)
        if strict
        else {}
    )  # fmt: skip
    for i in loose:
        if i.dest_key not in index:
            i.status = "copy"
            continue
        same_size = index[i.dest_key] == i.source.size
        if not strict:
            i.status = "present" if same_size else "conflict"
        elif (head := heads.get(i.dest_key)) is None:
            i.status = "copy"
        elif (stored := _stored_etag(head)) is None:
            i.status = "conflict"
        else:
            i.status = "present" if same_size and stored == i.source.etag else "copy"
        if i.status == "conflict" and overwrite:
            i.status = "copy"


def _plan_area(
    source,
    dest,
    area: Area,
    folders: list[Folder],
    loose: list[Item],
    catalog: dict | None,
    *,
    overwrite: bool,
    trust_catalog: bool,
    workers: int,
) -> None:
    fixed = folders

    def location(f: Folder) -> str:
        return f"s3://{area.dest_bucket}/{f.dest_prefix}"

    in_catalog = {f for f in fixed if catalog is not None and location(f) in catalog}

    # One listing of the destination per dataset folder, as close to the selection as the
    # keys allow. With the catalog, only for datasets with a folder it doesn't vouch for.
    keys_by_id: dict[str, list[str]] = defaultdict(list)
    for f in fixed:
        keys_by_id[f.dataset_id] += [i.dest_key for i in f.items]
    for i in loose:
        keys_by_id[i.source.dataset_id].append(i.dest_key)

    def index_for(ids: set[str]) -> dict[str, int]:
        prefixes = [_common_prefix(keys_by_id[d]) for d in ids if keys_by_id[d]]
        return _dest_index(dest, area.dest_bucket, prefixes, workers)

    if catalog is None:
        listed = set(keys_by_id)
    else:
        listed = {f.dataset_id for f in fixed if f not in in_catalog}
        listed |= {i.source.dataset_id for i in loose}
    index = index_for(listed)

    def marker_dest(f: Folder) -> str:
        return dest_key(area, f.marker)

    claimed = [f for f in fixed if f in in_catalog or marker_dest(f) in index]
    # One HEAD of each marker: confirms a catalog row, and catches a version that's at both
    # ends but different (Azure ingested it too). --trust-catalog skips it for catalog rows.
    check = [f for f in claimed if not (trust_catalog and f in in_catalog)]
    heads = _heads(dest, area.dest_bucket, [marker_dest(f) for f in check], workers)
    # No stamped source ETag: not copied by this script (Azure ingested it, say). Same size
    # proves little there, since two runs' configs differ only in timestamps, so compare the two
    # config.jsons' bytes: small, and rare.
    unstamped = [
        f
        for f in check
        if (head := heads[marker_dest(f)]) is not None and _stored_etag(head) is None
    ]

    def same_bytes(f: Folder) -> bool:
        return _read(source, area.source_bucket, f.marker) == _read(
            dest, area.dest_bucket, marker_dest(f)
        )

    with ThreadPoolExecutor(max_workers=workers) as pool:
        identical = dict(zip(unstamped, pool.map(same_bytes, unstamped)))
    gone: set[str] = set()
    for f in claimed:
        if f in check:
            head = heads[marker_dest(f)]
            if head is None:
                gone.add(f.dataset_id)
                continue
            if f in identical:
                same = identical[f]
            else:
                same = _stored_etag(head) == f.marker_item.source.etag
            if not same:
                f.complete, f.status = True, "conflict"
                f.reason = "at both ends, config.json differs; not overwritten"
                f.set_items("conflict")
                continue
        f.complete, f.status = True, "present"
        f.set_items("present")
    # Catalog rows for folders that aren't there: list those datasets too.
    if gone - listed:
        index.update(index_for(gone - listed))
    for f in fixed:
        if not f.complete:
            _plan_incomplete(f, index, overwrite)
    _plan_loose(dest, area, loose, index, overwrite, workers)


def _verify(dest, items: list[Item], workers: int) -> None:
    """Every present object's stamped source ETag, against DigitalOcean's. Missing (a folder
    an older run marked complete too early) means copy it."""

    def check(item: Item) -> None:
        head = _head(dest, item.dest_bucket, item.dest_key)
        if head is None:
            item.status = "copy"
            return
        stored = _stored_etag(head)
        if stored is None:
            item.status = "unverified"
        elif stored != item.source.etag:
            item.status = "conflict"

    with ThreadPoolExecutor(max_workers=workers) as pool:
        for future in as_completed(pool.submit(check, i) for i in items):
            future.result()


def _sort_publishing(
    area: Area, objects: list[SourceObject], result: Plan, publish_only: bool = False
) -> list[SourceObject]:
    """Drops build/, plan/ and retired products, and records what's outside the layout.
    `publish_only` drops drafts and what's outside the layout too."""
    kept = []
    other: dict[str, list[int]] = defaultdict(lambda: [0, 0])
    retired: dict[str, list[int]] = defaultdict(lambda: [0, 0])
    for o in objects:
        rest = o.key[len(area.source_prefix) :]
        prefix = rest.split("/")[0]
        if prefix in SKIPPED_PUBLISHING_PREFIXES:
            cell = retired[f"{prefix}/"]
            cell[0] += 1
            cell[1] += o.size
            continue
        kind, _ = publishing_key(rest)
        if kind == "skip":
            result.publishing_skipped += 1
            continue
        if publish_only and (kind != "layout" or rest.split("/")[1] != "publish"):
            result.publishing_not_published += 1
            continue
        if kind == "other":
            cell = other[outside_layout_prefix(rest)]
            cell[0] += 1
            cell[1] += o.size
        kept.append(o)
    result.publishing_other.update({p: (n, b) for p, (n, b) in sorted(other.items())})
    result.publishing_retired.update(
        {p: (n, b) for p, (n, b) in sorted(retired.items())}
    )
    return kept


def plan(
    source,
    dest,
    areas: dict[AreaName, Area],
    selection: Selection,
    sources: list[InboxSource],
    *,
    overwrite: bool = False,
    verify: bool = False,
    workers: int = 8,
    unmatched: dict[AreaName, Unmatched] | None = None,
    catalog: dict | None = None,
    trust_catalog: bool = False,
) -> Plan:
    """What to copy: every selected source object, with what the destination already has.

    Version folders (and publishing's) are whole: present when their marker is at the
    destination, found from `catalog` (see load_catalog) where it covers the area, otherwise by
    listing; the plan is the same either way. A folder at both ends that differs is a
    conflict, never overwritten. Other objects are compared one by
    one; `overwrite` replaces those that differ. With `verify`, every present object is checked
    against the source ETag stamped on it at copy time.
    """
    result = Plan()
    for name in selection.areas:
        area = areas[name]
        found = None
        if unmatched is not None and area.kind == "inbox":
            found = unmatched.setdefault(name, Unmatched())
        objects = [
            o
            for o in list_area(source, area, selection, sources, found)
            if selection.keeps(area, o.key)
        ]
        objects = filter_versions(source, area, objects, selection, workers)
        if area.kind == "plain":
            objects = _sort_publishing(area, objects, result, selection.publish_only)
        logger.info(f"{name}: {len(objects)} objects selected in {area.source_bucket}")
        area_catalog = catalog if catalog_covers(area) else None
        result.presence[name] = "catalog" if area_catalog is not None else "listing"
        if not objects:
            continue
        items = [Item(o, area.dest_bucket, dest_key(area, o.key)) for o in objects]
        folders, loose = group_folders(area, items)
        _plan_area(
            source,
            dest,
            area,
            folders,
            loose,
            area_catalog,
            overwrite=overwrite,
            trust_catalog=trust_catalog,
            workers=workers,
        )
        result.items += items
        result.folders += folders

    if verify:
        _verify(dest, [i for i in result.items if i.status == "present"], workers)
        for f in result.folders:
            if f.status == "present" and any(i.status == "copy" for i in f.items):
                f.status, f.reason = "copy", "incomplete at destination (--verify)"
        if overwrite:
            for i in result.items:
                # Never inside a complete version folder.
                if i.status == "conflict" and (
                    i.folder is None or not i.folder.complete
                ):
                    i.status = "copy"
    return result


# --- copying ---------------------------------------------------------------------------------


def copy_metadata(source_metadata: dict, last_modified: datetime, etag: str) -> dict:
    """DigitalOcean's metadata in the Azure-safe form (date-created -> date_created). An
    object with no date_created gets its LastModified, so archive dates survive the copy."""
    metadata = s3_metadata.for_write(s3_metadata.for_read(source_metadata))
    if s3_metadata.DATE_CREATED not in metadata:
        metadata[s3_metadata.DATE_CREATED] = last_modified.astimezone(
            ZoneInfo("America/New_York")
        ).isoformat()
    metadata[SOURCE_ETAG] = etag
    return metadata


def transfer_config(part_size_mb: int, threads_per_file: int) -> TransferConfig:
    part = part_size_mb * 1024 * 1024
    config = TransferConfig(
        multipart_threshold=part,
        multipart_chunksize=part,
        max_concurrency=threads_per_file,
        use_threads=threads_per_file > 1,
    )
    # A DO body isn't seekable, so s3transfer buffers parts in memory: cap them per object.
    config.max_in_memory_upload_chunks = threads_per_file + 1
    return config


def copy_one(source, dest, areas, item: Item, config: TransferConfig, attempts=3):
    area = areas[item.source.area]
    for attempt in range(1, attempts + 1):
        try:
            obj = source.get_object(Bucket=area.source_bucket, Key=item.source.key)
            extra = {
                "Metadata": copy_metadata(
                    obj.get("Metadata", {}), obj["LastModified"], _etag(obj["ETag"])
                )
            }
            if obj.get("ContentType"):
                extra["ContentType"] = obj["ContentType"]
            # Streams: the body is read one part at a time, never whole.
            dest.upload_fileobj(
                obj["Body"],
                item.dest_bucket,
                item.dest_key,
                ExtraArgs=extra,
                Config=config,
            )
            return
        except ClientError as e:
            if e.response["Error"]["Code"] in s3.MISSING_OBJECT_CODES:
                raise
            if attempt == attempts:
                raise
            logger.warning(f"{item.source.key}: {e}; retrying ({attempt})")
            time.sleep(2**attempt)
        except Exception as e:
            if attempt == attempts:
                raise
            logger.warning(f"{item.source.key}: {e}; retrying ({attempt})")
            time.sleep(2**attempt)


def finish_folder(source, dest, areas, folder: Folder, config: TransferConfig):
    """After the rest of the folder: the marker goes up."""
    copy_one(source, dest, areas, folder.marker_item, config)


class _Progress:
    def __init__(self, total_objects: int, total_bytes: int, every_seconds: float):
        self.total_objects, self.total_bytes = total_objects, total_bytes
        self.objects = self.bytes = 0
        self.start = self.last = time.monotonic()
        self.every = every_seconds
        self.lock = threading.Lock()

    def add(self, size: int) -> None:
        with self.lock:
            self.objects += 1
            self.bytes += size
            now = time.monotonic()
            if now - self.last >= self.every or self.objects == self.total_objects:
                self.last = now
                logger.info(self.line())

    def line(self) -> str:
        elapsed = max(time.monotonic() - self.start, 1e-6)
        rate = self.bytes / elapsed
        left = (self.total_bytes - self.bytes) / rate if rate else 0
        return (
            f"{self.objects}/{self.total_objects} objects, "
            f"{_size(self.bytes)}/{_size(self.total_bytes)}, "
            f"{_size(rate)}/s, about {_duration(left)} left"
        )


def execute(
    source,
    dest,
    areas,
    items: list[Item],
    *,
    workers: int,
    part_size_mb: int,
    threads_per_file: int = 4,
    log_every_seconds: float = 30,
    on_item: Callable[[Item, Exception | None], None] | None = None,
) -> list[tuple[Item, Exception]]:
    """Copy every `copy` item. A folder's marker is only submitted once the folder's other
    files have all copied, so concurrency can't put it up first; a failed file holds it back.
    `on_item` hears about each item as it finishes (None, or its error), in this thread."""
    todo = [i for i in items if i.status == "copy"]
    markers = {i.folder: i for i in todo if i.is_marker and i.folder is not None}
    files = [i for i in todo if not i.is_marker]
    # Big files first: they set the run's length, and small ones fill in around them.
    files.sort(key=lambda i: -i.source.size)
    waiting: Counter = Counter(i.folder for i in files if i.folder in markers)
    blocked: set[Folder] = set()
    config = transfer_config(part_size_mb, threads_per_file)
    progress = _Progress(len(todo), sum(i.source.size for i in todo), log_every_seconds)
    failures: list[tuple[Item, Exception]] = []
    with ThreadPoolExecutor(max_workers=workers) as pool:
        futures: dict = {}

        def finish(folder: Folder) -> None:
            future = pool.submit(finish_folder, source, dest, areas, folder, config)
            futures[future] = markers[folder]

        for i in files:
            futures[pool.submit(copy_one, source, dest, areas, i, config)] = i
        for folder in markers:
            if not waiting[folder]:
                finish(folder)
        while futures:
            done, _ = wait(futures, return_when=FIRST_COMPLETED)
            for future in done:
                item = futures.pop(future)
                folder = item.folder
                try:
                    future.result()
                except Exception as e:
                    logger.error(f"Failed: {item.source.key} -> {item.dest_key}: {e}")
                    failures.append((item, e))
                    if folder is not None:
                        blocked.add(folder)
                    if on_item:
                        on_item(item, e)
                    continue
                progress.add(item.source.size)
                if on_item:
                    on_item(item, None)
                if folder is None:
                    continue
                if item.is_marker:
                    folder.done = True
                elif folder in markers:
                    waiting[folder] -= 1
                    if not waiting[folder] and folder not in blocked:
                        finish(folder)
    for folder in {i.folder for i in files if i.folder is not None} - set(markers):
        folder.done = folder not in blocked
    logger.info(f"Done: {progress.line()}; {len(failures)} failed")
    return failures


# --- reporting -------------------------------------------------------------------------------


def _size(n: float) -> str:
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if abs(n) < 1024 or unit == "TB":
            return f"{n:.1f} {unit}" if unit != "B" else f"{int(n)} B"
        n /= 1024
    return f"{n:.1f} TB"


def _duration(seconds: float) -> str:
    if seconds < 90:
        return f"{seconds:.0f}s"
    if seconds < 90 * 60:
        return f"{seconds / 60:.0f}m"
    return f"{seconds / 3600:.1f}h"


def _folder_line(folders: list[Folder]) -> str:
    to_copy = [f for f in folders if f.status == "copy"]
    size = sum(i.source.size for f in to_copy for i in f.items if i.status == "copy")
    return (
        f"folders: {sum(f.status == 'present' for f in folders)} present (skipped), "
        f"{len(to_copy)} to copy ({_size(size)}), "
        f"{sum(f.status == 'conflict' for f in folders)} conflict"
    )


def summary(
    result: Plan,
    areas: dict[AreaName, Area],
    unmatched: dict[AreaName, Unmatched] | None = None,
    top: int = 25,
    samples: int = 3,
) -> str:
    items = result.items
    lines = []
    statuses = ("copy", "present", "conflict", "unverified")
    by_area: dict[str, list[Item]] = defaultdict(list)
    for i in items:
        by_area[i.source.area].append(i)
    folders_by_area: dict[str, list[Folder]] = defaultdict(list)
    for f in result.folders:
        folders_by_area[f.area].append(f)

    def counts(group: list[Item]) -> str:
        cells = []
        for status in statuses:
            matching = [i for i in group if i.status == status]
            if matching or status in ("copy", "present"):
                size = sum(i.source.size for i in matching)
                cells.append(f"{status} {len(matching)} ({_size(size)})")
        return ", ".join(cells)

    if result.presence:
        lines.append(
            "Destination presence from: "
            + ", ".join(f"{name} {how}" for name, how in result.presence.items())
        )
    lines.append("By area:")
    for name, group in by_area.items():
        a = areas[name]  # type: ignore[index]
        lines.append(
            f"  {name:<14} {a.source_bucket}/{a.source_prefix} -> "
            f"{a.dest_bucket}/{a.dest_prefix}: {counts(group)}"
        )
        if folders_by_area[name]:
            lines.append(f"  {'':<14} {_folder_line(folders_by_area[name])}")
        if unmatched and (u := unmatched.get(name)) and u.count:  # type: ignore[call-overload]
            lines.append(
                f"  {'':<14} not read by any template, not copied: {u.count} "
                f"({_size(u.size)}), e.g. {', '.join(u.sample[:3])}"
            )

    by_dataset: dict[tuple[str, str], list[Item]] = defaultdict(list)
    for i in items:
        by_dataset[(i.source.area, i.source.dataset_id)].append(i)
    ranked = sorted(
        by_dataset.items(),
        key=lambda kv: -sum(i.source.size for i in kv[1] if i.status == "copy"),
    )
    lines.append(f"Largest datasets to copy (top {top} of {len(ranked)}):")
    for (area, dataset_id), group in ranked[:top]:
        lines.append(f"  {area:<14} {dataset_id or '-':<40} {counts(group)}")

    lines.append("Sample mappings:")
    for name, group in by_area.items():
        a = areas[name]  # type: ignore[index]
        for i in [i for i in group if i.status == "copy"][:samples]:
            lines.append(
                f"  {a.source_bucket}/{i.source.key}  ->  {i.dest_bucket}/{i.dest_key}"
            )

    if result.publishing_skipped:
        lines.append(
            f"Publishing build/ and plan/: {result.publishing_skipped} objects, not copied."
        )
    if result.publishing_not_published:
        lines.append(
            f"Publishing drafts and keys outside the layout: "
            f"{result.publishing_not_published} objects, not copied (published only)."
        )
    if result.publishing_retired:
        lines.append("Publishing, retired products, not copied:")
        for prefix, (n, size) in result.publishing_retired.items():
            lines.append(f"  {prefix:<40} {n} ({_size(size)})")
    if result.publishing_other:
        lines.append(
            "Publishing outside the layout, copied with db-* folders renamed "
            f"({len(result.publishing_other)} prefix(es)):"
        )
        for prefix, (n, size) in result.publishing_other.items():
            lines.append(f"  {prefix:<40} {n} ({_size(size)})")

    version_conflicts = [
        f for f in result.folders if f.status == "conflict" and f.complete
    ]
    if version_conflicts:
        lines.append(
            f"Version conflicts (at both ends, different; never overwritten), "
            f"{len(version_conflicts)}, first {min(top, len(version_conflicts))}:"
        )
        for f in version_conflicts[:top]:
            lines.append(f"  {areas[f.area].dest_bucket}/{f.dest_prefix}")

    conflicts = [
        i
        for i in items
        if i.status == "conflict" and not (i.folder and i.folder.complete)
    ]
    if conflicts:
        lines.append(
            f"Conflicts (destination differs; skipped without --overwrite), "
            f"first {min(10, len(conflicts))} of {len(conflicts)}:"
        )
        lines += [f"  {i.dest_bucket}/{i.dest_key}" for i in conflicts[:10]]

    to_copy = sum(i.source.size for i in items if i.status == "copy")
    lines.append(
        f"Total to copy: {sum(i.status == 'copy' for i in items)} objects, {_size(to_copy)}."
    )
    if to_copy:
        estimates = ", ".join(
            f"{_duration(to_copy / (mb * 1024 * 1024))} at {mb} MB/s"
            for mb in (10, 25, 50, 100)
        )
        lines.append(f"Estimated time: {estimates}.")
    return "\n".join(lines)


def execute_summary(result: Plan) -> str:
    touched = [f for f in result.folders if any(i.status == "copy" for i in f.items)]
    done = sum(f.done for f in touched)
    line = f"Folders completed: {done} of {len(touched)}"
    if done < len(touched):
        line += " (the rest have no marker yet: rerun to finish them)"
    return line + "."


REFRESH_HINT = (
    "Next: materialize `version_catalog` in Dagster (group `catalog`) so the catalog, and "
    "then the ingest_mirror sensor, see what was copied."
)


# --- clients ---------------------------------------------------------------------------------


class MigrationConfigError(RuntimeError):
    pass


def _required(name: str) -> str:
    value = os.environ.get(name)
    if not value:
        raise MigrationConfigError(f"{name} is not set.")
    return value


def clients(dest_endpoint: str | None, ca_bundle: str | None):
    """(source, destination) clients, built with dcpy.utils.s3.client so the endpoint
    resolver and DCPY_S3_ENDPOINT_DENYLIST apply. The source is DigitalOcean, so a denylist
    that refuses it is an error here, not something to work around."""
    source_endpoint = _required("AWS_S3_ENDPOINT")
    dest_endpoint = dest_endpoint or _required("AZ_S3_ENDPOINT")
    if s3.endpoint_host(source_endpoint) == s3.endpoint_host(dest_endpoint):
        raise MigrationConfigError(
            f"Source and destination are the same host: {source_endpoint}"
        )
    try:
        s3.resolve_endpoint(source_endpoint)
    except s3.S3ConfigError as e:
        raise MigrationConfigError(
            f"{e} This script reads DigitalOcean: unset {s3.ENDPOINT_DENYLIST_ENV_VAR} "
            "for this run (e.g. `env -u DCPY_S3_ENDPOINT_DENYLIST ...`)."
        ) from e
    source = s3.client(
        endpoint=source_endpoint,
        access_key_id=_required("AWS_ACCESS_KEY_ID"),
        secret_access_key=_required("AWS_SECRET_ACCESS_KEY"),
    )
    dest = s3.client(
        endpoint=dest_endpoint,
        access_key_id=_required("AZ_S3_ACCESS_KEY_ID"),
        secret_access_key=_required("AZ_S3_SECRET_ACCESS_KEY"),
        verify=ca_bundle or None,
    )
    return source, dest


def dagster_clients(buckets: Buckets | None = None):
    """(source, destination) clients for a process configured as the runner is: DigitalOcean
    through DO_S3_ENDPOINT / DO_S3_ACCESS_KEY_ID / DO_S3_SECRET_ACCESS_KEY (as the
    do.edm.recipes.datasets connector reads it, exempt from DCPY_S3_ENDPOINT_DENYLIST), and the
    gateway through the AWS_* environment. One host for both (the stack's stand-in) is allowed
    only when no source bucket is a destination bucket."""
    source_endpoint = os.environ.get("DO_S3_ENDPOINT") or DIGITALOCEAN_ENDPOINT
    source = s3.client(
        endpoint=source_endpoint,
        access_key_id=_required("DO_S3_ACCESS_KEY_ID"),
        secret_access_key=_required("DO_S3_SECRET_ACCESS_KEY"),
        denylist_exempt=True,
    )
    dest = s3.client()
    same_host = s3.endpoint_host(source_endpoint) == s3.endpoint_host(
        dest.meta.endpoint_url
    )
    if buckets is None:
        return source, dest
    sources = {
        buckets.source_recipes,
        buckets.source_private,
        buckets.source_publishing,
    }
    shared = sources & {buckets.dest_recipes, buckets.dest_publishing}
    if same_host and shared:
        raise MigrationConfigError(
            f"Source and destination are the same host ({source_endpoint}) and share "
            f"bucket(s) {', '.join(sorted(shared))}"
        )
    return source, dest


DIGITALOCEAN_ENDPOINT = "https://nyc3.digitaloceanspaces.com"


def buckets_from_env() -> Buckets:
    """DigitalOcean's buckets (DO_RECIPES_BUCKET, DO_PRIVATE_BUCKET, DO_PUBLISHING_BUCKET),
    defaulting to their edm-* names, and Azure's (RECIPES_BUCKET, PUBLISHING_BUCKET),
    defaulting to `recipes` and `products`."""
    env = os.environ.get
    defaults = Buckets()
    return Buckets(
        source_recipes=env("DO_RECIPES_BUCKET") or defaults.source_recipes,
        source_private=env("DO_PRIVATE_BUCKET") or defaults.source_private,
        source_publishing=env("DO_PUBLISHING_BUCKET") or defaults.source_publishing,
        dest_recipes=env("RECIPES_BUCKET") or defaults.dest_recipes,
        dest_publishing=env("PUBLISHING_BUCKET") or defaults.dest_publishing,
    )


# --- CLI -------------------------------------------------------------------------------------

app = typer.Typer(
    add_completion=False,
    help="Copy DigitalOcean Spaces into Azure Blob through the gateway (temporary).",
)


@app.command("copy")
def migrate(
    area: list[str] = typer.Option(
        list(ALL_AREAS), "--area", "-a", help=f"Repeatable. One of {', '.join(ALL_AREAS)}."
    ),
    dataset: list[str] = typer.Option(
        [], "--dataset", "-d", help="Repeatable. Dataset id or glob (template id for inbox, product for publishing)."
    ),
    datasets_file: Path | None = typer.Option(
        None, help="File of dataset ids/globs, one per line; # comments allowed."
    ),
    versions_since: datetime | None = typer.Option(
        None, formats=["%Y%m%d"], help="YYYYMMDD. Only version folders written on or after it."
    ),
    execute_: bool = typer.Option(False, "--execute", help="Copy. Without it, a dry run."),
    overwrite: bool = typer.Option(
        False, help="Replace objects that differ at the destination. Never complete version folders."
    ),
    trust_catalog: bool = typer.Option(
        False, help="Skip the config.json HEAD for folders the version catalog lists: faster, but misses version conflicts and stale rows."
    ),
    verify: bool = typer.Option(False, help="Also check present objects' stored source ETag."),
    include_unmatched_inbox: bool = typer.Option(
        False, help="Inbox areas: also copy files no template reads (not with --dataset)."
    ),
    workers: int = typer.Option(8, help="Objects copied at once."),
    part_size_mb: int = typer.Option(16, help="Multipart part size and threshold, MB."),
    threads_per_file: int = typer.Option(4, help="Parallel parts per large object."),
    dest_endpoint: str | None = typer.Option(
        None, envvar="AZ_S3_ENDPOINT", show_envvar=True, help="Gateway URL."
    ),
    ca_bundle: str | None = typer.Option(
        None, envvar="AZ_S3_CA_BUNDLE", show_envvar=True, help="CA bundle for the gateway's certificate."
    ),
    recipes_root_folder: str = typer.Option(
        default_factory=recipes_root_folder_from_env, help="Destination folder for datasets/ and raw/ (env AZ_RECIPES_BUCKET_ROOT_FOLDER, RECIPES_BUCKET_ROOT_FOLDER)."
    ),
    templates_dir: Path = typer.Option(DEFAULT_TEMPLATES_DIR),
    source_recipes_bucket: str = typer.Option("edm-recipes", rich_help_panel="Buckets"),
    source_private_bucket: str = typer.Option("edm-private", rich_help_panel="Buckets"),
    source_publishing_bucket: str = typer.Option("edm-publishing", rich_help_panel="Buckets"),
    dest_recipes_bucket: str = typer.Option(
        DEFAULT_RECIPES_BUCKET, envvar="AZ_RECIPES_BUCKET", rich_help_panel="Buckets"
    ),
    dest_publishing_bucket: str = typer.Option(
        DEFAULT_PUBLISHING_BUCKET, envvar="AZ_PUBLISHING_BUCKET", rich_help_panel="Buckets"
    ),
):  # fmt: skip
    """Copy DigitalOcean Spaces into Azure Blob through the gateway. Dry run unless --execute."""
    unknown = set(area) - set(ALL_AREAS)
    if unknown:
        raise typer.BadParameter(f"Unknown area(s): {', '.join(sorted(unknown))}")
    patterns = list(dataset) + (
        read_datasets_file(datasets_file) if datasets_file else []
    )
    selection = Selection(
        areas=tuple(a for a in ALL_AREAS if a in area),  # type: ignore[misc]
        datasets=tuple(patterns),
        versions_since=versions_since.date() if versions_since else None,
        include_unmatched_inbox=include_unmatched_inbox,
    )
    buckets = Buckets(
        source_recipes_bucket,
        source_private_bucket,
        source_publishing_bucket,
        dest_recipes_bucket,
        dest_publishing_bucket,
    )
    areas = mapping(buckets, recipes_root_folder)
    try:
        source, dest = clients(dest_endpoint, ca_bundle)
    except (MigrationConfigError, s3.S3ConfigError) as e:
        typer.echo(f"Error: {e}", err=True)
        raise typer.Exit(2)
    logger.info(
        f"Source {source.meta.endpoint_url} -> destination {dest.meta.endpoint_url}"
    )

    covered = {
        areas[a].dest_prefix for a in selection.areas if catalog_covers(areas[a])
    }
    catalog = load_catalog(dest_recipes_bucket, covered) if covered else None

    unmatched: dict[AreaName, Unmatched] = {}
    result = plan(
        source,
        dest,
        areas,
        selection,
        inbox_sources(templates_dir),
        overwrite=overwrite,
        verify=verify,
        workers=workers,
        unmatched=unmatched,
        catalog=catalog,
        trust_catalog=trust_catalog,
    )
    typer.echo(summary(result, areas, unmatched))
    if not execute_:
        typer.echo("Dry run: nothing copied. Add --execute to copy.")
        return
    failures = execute(
        source,
        dest,
        areas,
        result.items,
        workers=workers,
        part_size_mb=part_size_mb,
        threads_per_file=threads_per_file,
    )
    typer.echo(execute_summary(result))
    typer.echo(REFRESH_HINT)
    if failures:
        typer.echo(f"{len(failures)} objects failed; rerun to retry them.", err=True)
        raise typer.Exit(1)


@app.command("root-set")
def root_set_command(
    source_recipes_bucket: str = typer.Option("edm-recipes"),
    source_publishing_bucket: str = typer.Option("edm-publishing"),
    show: int = typer.Option(20, help="Untraceable, unresolved and largest entries to list."),
):  # fmt: skip
    """The root set on DigitalOcean (reads only; AWS_* is DigitalOcean here, as for `copy`):
    the dataset versions builds used, plus each dataset's latest, and the raw folders builds
    and recipes read straight from the raw store."""
    from dcpy.gde import migrate_root_set

    source = s3.client(
        endpoint=_required("AWS_S3_ENDPOINT"),
        access_key_id=_required("AWS_ACCESS_KEY_ID"),
        secret_access_key=_required("AWS_SECRET_ACCESS_KEY"),
    )
    found, archived = migrate_root_set.gather(
        source,
        recipes_bucket=source_recipes_bucket,
        publishing_bucket=source_publishing_bucket,
    )
    typer.echo(root_set_summary(found, archived, show))


@app.command("show")
def show_command(
    key: str | None = typer.Option(None, help="One product prefix or dataset id."),
):
    """The manifest's progress (DCPY_CATALOG_PG_URL): rows, objects and bytes by area and
    status."""
    from dcpy.gde import migrate_runs

    typer.echo(migrate_runs.show(key))


def root_set_summary(found, archived, show: int = 20) -> str:
    def size(pairs) -> str:
        return _size(sum(archived[d][v].bytes for d, v in pairs))

    every = {(d, v) for d, found_v in archived.items() for v in found_v}
    built, latest_only = found.build_used, found.latest_only
    from_publish = found.published_pairs
    largest = sorted(latest_only, key=lambda k: -archived[k[0]][k[1]].bytes)[:show]
    lines = [
        f"Root set: {len(found.pairs)} of {len(every)} archived dataset versions, "
        f"{size(found.pairs)} of {size(every)} ({len(found.versions)} of {len(archived)} "
        "datasets).",
        f"  used by a build: {len(built)} ({size(built)}); only by drafts or builds, "
        f"not a published version: {len(built - from_publish)} ({size(built - from_publish)})",
        f"  latest, used by no build: {len(latest_only)} ({size(latest_only)}); largest:",
        *(f"    {d} {v} ({_size(archived[d][v].bytes)})" for d, v in largest),
        f"Published versions with no traceable inputs: {len(found.untraceable)}",
        *(f"  {p}" for p in found.untraceable[:show]),
        f"Inputs not archived on DigitalOcean: {len(found.unresolved)}",
        *(
            f"  {d} {v} (used by {len(by)}, e.g. {min(by)})"
            for (d, v), by in sorted(found.unresolved.items())[:show]
        ),
        f"Raw folders read straight from the raw store: {len(found.raw)}",
        *(
            f"  {d} {v} (used by {len(by)}, e.g. {min(by)})"
            for (d, v), by in sorted(found.raw.items())[:show]
        ),
    ]
    return "\n".join(lines)


if __name__ == "__main__":
    app()

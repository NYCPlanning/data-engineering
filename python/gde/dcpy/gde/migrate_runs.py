"""The DigitalOcean -> Azure migration as two steps, through the manifest
(dcpy.gde.migrate_manifest): `plan` lists DigitalOcean and records one row per folder to copy;
`copy` copies one partition's pending rows with the migrate_do_to_azure engine and marks each as
it finishes. Dagster's migration assets (apps/dagster/migration.py) are thin wrappers.

What's planned:
- products: `<product>/publish/<version>/` for every product in migrate_root_set.PRODUCTS. Not
  drafts, builds, plans, or anything outside the layout.
- recipes, by dataset id: the root set's versions in datasets/ (migrate_root_set: what builds
  used, and each dataset's latest), the raw/ folders they were ingested from, the raw/ folders
  builds read straight from the raw store (the root set's `raw`: those build records name, and
  those current product recipes pin, e.g. CSCL's), every version in edm-private's datasets/ (to
  recipes/inbox/<id>/<version>/, area `private`: handed-over files with no config.json,
  complete when every source key is at the destination with its size), and the inbox files a template reads (in
  edm-private or edm-recipes/inbox/, to recipes/inbox/).

The engine's safety net stays: a folder's marker (config.json, build_metadata.json, ...) goes up
last, and a folder already complete at the destination is marked copied without copying.
"""

import hashlib
import json
from collections import defaultdict
from collections.abc import Iterable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from pathlib import Path

from dcpy.gde import migrate_do_to_azure as engine
from dcpy.gde import migrate_manifest as manifest
from dcpy.gde import migrate_root_set
from dcpy.gde.migrate_manifest import Row
from dcpy.utils.logging import logger

RECIPE_AREAS: tuple[engine.AreaName, ...] = (
    "datasets",
    "raw",
    "private",
    "inbox",
    "recipes_inbox",
)


### Planning
def _row_prefix(area: engine.Area, key: str) -> str:
    found = engine._folder_of(area, key)
    return found[0] if found else key


def _version(area: engine.Area, prefix: str) -> str:
    if not prefix.endswith("/"):
        return ""
    parts = prefix[len(area.source_prefix) :].split("/")
    if area.kind == "versioned":
        return parts[1]
    if area.kind == "plain":
        return parts[2]
    return ""


def rows_from_objects(
    area: engine.Area, objects: Iterable[engine.SourceObject]
) -> list[Row]:
    """One row per folder (engine.Folder's: a version folder, a published version), or per file
    outside one. Its fingerprint is a hash of its objects' keys, sizes and ETags."""
    grouped: dict[str, list[engine.SourceObject]] = defaultdict(list)
    for o in objects:
        grouped[_row_prefix(area, o.key)].append(o)
    rows = []
    for prefix, members in sorted(grouped.items()):
        lines = sorted(f"{o.key} {o.size} {o.etag}" for o in members)
        rows.append(
            Row(
                area=area.name,
                key=members[0].dataset_id,
                version=_version(area, prefix),
                source_bucket=area.source_bucket,
                source_prefix=prefix,
                dest_bucket=area.dest_bucket,
                dest_prefix=engine.dest_key(area, prefix),
                objects=len(members),
                bytes=sum(o.size for o in members),
                fingerprint=hashlib.sha1("\n".join(lines).encode()).hexdigest(),
            )
        )
    return rows


def _listed(source, area, selection, sources, workers) -> list[engine.SourceObject]:
    objects = [
        o
        for o in engine.list_area(source, area, selection, sources)
        if selection.keeps(area, o.key)
    ]
    objects = engine.filter_versions(source, area, objects, selection, workers)
    if area.kind == "plain":
        objects = engine._sort_publishing(
            area, objects, engine.Plan(), selection.publish_only
        )
    return objects


def _raw_for_root(
    source, area: engine.Area, objects, root: migrate_root_set.RootSet, workers: int
) -> list[engine.SourceObject]:
    """raw/ objects in folders whose config.json names a root-set version of their dataset."""
    wanted = root.versions
    configs = [
        o
        for o in objects
        if o.dataset_id in wanted
        and o.version
        and o.key == f"{area.source_prefix}{o.dataset_id}/{o.version}/config.json"
    ]

    def version_of(o: engine.SourceObject) -> str | None:
        try:
            body = source.get_object(Bucket=area.source_bucket, Key=o.key)["Body"]
            return str(json.loads(body.read()).get("version"))
        except (ValueError, AttributeError):
            return None

    with ThreadPoolExecutor(max_workers=workers) as pool:
        versions = list(pool.map(version_of, configs))
    keep = {
        (o.dataset_id, o.version)
        for o, v in zip(configs, versions)
        if v in wanted[o.dataset_id]
    }
    return [o for o in objects if (o.dataset_id, o.version) in keep]


def _raw_inputs(objects, root: migrate_root_set.RootSet) -> list[engine.SourceObject]:
    """raw/ objects in the folders builds read straight from the raw store (root.raw). Those
    not on DigitalOcean go to root.raw_unresolved."""
    wanted = root.raw_pairs
    found = [o for o in objects if (o.dataset_id, o.version) in wanted]
    listed = {(o.dataset_id, o.version) for o in found}
    for pair in wanted - listed:
        root.raw_unresolved[pair] = root.raw[pair]
    return found


def check_inbox_collisions(
    source, areas: dict[engine.AreaName, engine.Area], private: list[Row]
) -> None:
    """Private datasets land in the inbox as `inbox/<id>/`, beside the inbox files. Refuse a
    plan where an id is also a top-level inbox folder on DigitalOcean: edm-recipes/inbox/<id>/,
    or edm-private/<id>/ (which the inbox area copies to inbox/<id>/, renamed as
    engine.INBOX_RENAMES says)."""
    ids = {r.key for r in private}
    taken: dict[str, str] = {}
    for name in ("recipes_inbox", "inbox"):
        area = areas[name]
        for prefix in engine._top_level(source, area):
            folder = engine.inbox_key_to_azure(prefix[len(area.source_prefix) :])
            folder = folder.strip("/")
            if prefix.endswith("/") and folder in ids:
                taken[folder] = f"{area.source_bucket}/{prefix}"
    if taken:
        raise engine.MigrationConfigError(
            "Private dataset ids collide with inbox folders (both would land in inbox/<id>/): "
            + ", ".join(f"{k} ({v})" for k, v in sorted(taken.items()))
        )


@dataclass
class Planned:
    root_set: migrate_root_set.RootSet
    archived: migrate_root_set.Archived
    rows: list[Row]
    counts: manifest.UpsertCounts = field(default_factory=manifest.UpsertCounts)

    @property
    def recipe_keys(self) -> list[str]:
        return sorted({r.key for r in self.rows if r.area != manifest.PUBLISHING})

    @property
    def product_keys(self) -> list[str]:
        return sorted({r.key for r in self.rows if r.area == manifest.PUBLISHING})


def plan(
    source,
    buckets: engine.Buckets,
    *,
    recipes_root_folder: str = engine.DEFAULT_RECIPES_ROOT_FOLDER,
    templates_dir: Path = engine.DEFAULT_TEMPLATES_DIR,
    products: Iterable[str] = migrate_root_set.PRODUCTS,
    input_prefixes: Iterable[str] = migrate_root_set.INPUT_PREFIXES,
    products_dir: Path | None = None,
    workers: int = 16,
    record: bool = True,
) -> Planned:
    """Everything to copy, as manifest rows (reads DigitalOcean only), upserted into the
    manifest unless `record` is off. `products_dir`: the recipes whose raw pins count
    (configuration.PRODUCTS_DIR unless given)."""
    products = list(products)
    root, archived = migrate_root_set.gather(
        source,
        recipes_bucket=buckets.source_recipes,
        publishing_bucket=buckets.source_publishing,
        prefixes=input_prefixes,
        products_dir=products_dir,
    )
    areas = engine.mapping(buckets, recipes_root_folder)
    sources = engine.inbox_sources(templates_dir)
    S = engine.Selection

    def listed(selection: engine.Selection, name: engine.AreaName):
        return _listed(source, areas[name], selection, sources, workers)

    rows = rows_from_objects(
        areas["publishing"],
        listed(
            S(areas=("publishing",), datasets=tuple(products), publish_only=True),
            "publishing",
        ),
    )
    rows += rows_from_objects(
        areas["datasets"],
        listed(S(areas=("datasets",), folders=root.pairs), "datasets"),
    )
    raw = listed(S(areas=("raw",)), "raw")
    raw_wanted = {
        o.key: o
        for o in [
            *_raw_for_root(source, areas["raw"], raw, root, workers),
            *_raw_inputs(raw, root),
        ]
    }
    rows += rows_from_objects(areas["raw"], raw_wanted.values())
    private = rows_from_objects(
        areas["private"], listed(S(areas=("private",)), "private")
    )
    rows += private
    check_inbox_collisions(source, areas, private)
    for name in ("inbox", "recipes_inbox"):
        rows += rows_from_objects(areas[name], listed(S(areas=(name,)), name))
    # Inputs in edm-private (`source: edm.private`) aren't missing.
    in_private = {(r.key, r.version) for r in private}
    for pair in set(root.unresolved) & in_private:
        del root.unresolved[pair]

    planned = Planned(root, archived, rows)
    if record:
        planned.counts = manifest.upsert(rows)
    logger.info(
        f"Planned {len(rows)} rows: {planned.counts.added} new, "
        f"{planned.counts.reopened} changed at DigitalOcean, "
        f"{planned.counts.unchanged} already known"
    )
    return planned


### Copying
def _merge(plans: Iterable[engine.Plan]) -> engine.Plan:
    merged = engine.Plan()
    for p in plans:
        merged.items += p.items
        merged.folders += p.folders
    return merged


def buckets_of(rows: Iterable[Row]) -> engine.Buckets:
    """The buckets a partition's rows name, the rest from the environment."""
    defaults = engine.buckets_from_env()
    found: dict[str, str] = {}
    for r in rows:
        if r.area in ("datasets", "raw", "recipes_inbox"):
            found["source_recipes"] = r.source_bucket
        elif r.area in ("private", "inbox"):
            found["source_private"] = r.source_bucket
        else:
            found["source_publishing"] = r.source_bucket
        dest = "dest_publishing" if r.area == manifest.PUBLISHING else "dest_recipes"
        found[dest] = r.dest_bucket
    return engine.Buckets(**{**defaults.__dict__, **found})


@dataclass
class Copied:
    rows: list[Row]  # those the run looked at
    executed: bool
    objects_copied: int = 0
    bytes_copied: int = 0
    failures: list[str] = field(default_factory=list)  # "<source prefix>: <error>"

    def metadata(self) -> dict:
        by_status: dict[str, int] = defaultdict(int)
        for r in self.rows:
            by_status[r.status] += 1
        return {
            "executed": self.executed,
            "rows": len(self.rows),
            "rows_by_status": dict(by_status),
            "objects_copied": self.objects_copied,
            "bytes_copied": self.bytes_copied,
            "failed": len(self.failures),
        }


def copy(
    source,
    dest,
    key: str,
    *,
    products: bool,
    execute_: bool = False,
    verify: bool = False,
    workers: int = 8,
    part_size_mb: int = 16,
    threads_per_file: int = 4,
    recipes_root_folder: str = engine.DEFAULT_RECIPES_ROOT_FOLDER,
    templates_dir: Path = engine.DEFAULT_TEMPLATES_DIR,
) -> Copied:
    """One partition: a product's (DigitalOcean prefix) or a dataset id's rows, the pending and
    failed ones (and with `verify`, the copied ones too). Without `execute_`, only logs them.

    Each row ends copied (also when it was already complete at the destination), verified
    (`verify`: every object there, stamped with DigitalOcean's ETag), or failed with its error
    (a copy failed, or the destination differs: never overwritten)."""
    statuses: list[manifest.Status] = ["pending", "failed"]
    if verify:
        statuses.append("copied")
    rows = manifest.rows(key=key, products=products, statuses=statuses)
    if not execute_:
        for r in rows:
            logger.info(
                f"Would copy ({r.status}): {r.source_bucket}/{r.source_prefix} -> "
                f"{r.dest_bucket}/{r.dest_prefix}, {r.objects} objects, "
                f"{engine._size(r.bytes)}"
            )
        logger.info(
            f"Dry run: {len(rows)} rows, {sum(r.objects for r in rows)} objects, "
            f"{engine._size(sum(r.bytes for r in rows))}"
        )
        return Copied(rows, executed=False)
    result = Copied(rows, executed=True)
    if not rows:
        return result
    same_host = engine.s3.endpoint_host(
        source.meta.endpoint_url
    ) == engine.s3.endpoint_host(dest.meta.endpoint_url)
    if same_host and any(r.source_bucket == r.dest_bucket for r in rows):
        raise engine.MigrationConfigError(
            "Source and destination are the same host, and a row copies within one bucket"
        )

    areas = engine.mapping(buckets_of(rows), recipes_root_folder)
    by_area: dict[str, list[Row]] = defaultdict(list)
    for r in rows:
        by_area[r.area].append(r)
    covered = {
        areas[a].dest_prefix  # type: ignore[index]
        for a in by_area
        if engine.catalog_covers(areas[a])  # type: ignore[index]
    }
    catalog = (
        engine.load_catalog(areas["datasets"].dest_bucket, covered) if covered else None
    )
    found = _merge(
        engine.plan(
            source,
            dest,
            areas,
            engine.Selection(
                areas=(area,),  # type: ignore[arg-type]
                datasets=(key,),
                only=frozenset(r.source_prefix for r in area_rows),
                publish_only=area == manifest.PUBLISHING,
            ),
            engine.inbox_sources(templates_dir),
            verify=verify,
            workers=workers,
            catalog=catalog,
        )
        for area, area_rows in by_area.items()
    )

    row_of = {(r.area, r.source_prefix): r for r in rows}
    items: dict[tuple[str, str], list[engine.Item]] = defaultdict(list)
    for i in found.items:
        area = areas[i.source.area]
        prefix = _row_prefix(area, i.source.key)
        if (i.source.area, prefix) in row_of:
            items[(i.source.area, prefix)].append(i)
            if not i.dest_key.startswith(row_of[(i.source.area, prefix)].dest_prefix):
                raise engine.MigrationConfigError(
                    f"{i.dest_key} isn't under its row's {row_of[(i.source.area, prefix)].dest_prefix}: "
                    "the destination's root folder differs from the plan's"
                )

    remaining: dict[tuple[str, str], int] = {}
    errors: dict[tuple[str, str], list[str]] = defaultdict(list)
    with manifest.Marker() as marker:
        for k, r in row_of.items():
            members = items.get(k, [])
            if not members:
                marker.mark(r, "failed", "nothing at DigitalOcean under it any more")
                result.failures.append(f"{r.source_prefix}: gone at DigitalOcean")
                continue
            conflicts = [i for i in members if i.status == "conflict"]
            if conflicts:
                folder = conflicts[0].folder
                why = (folder.reason if folder else "") or "differs at the destination"
                marker.mark(r, "failed", f"conflict: {why}")
                result.failures.append(f"{r.source_prefix}: conflict: {why}")
                continue
            to_copy = [i for i in members if i.status == "copy"]
            if to_copy:
                remaining[k] = len(to_copy)
            elif verify and all(i.status == "present" for i in members):
                marker.mark(r, "verified")
            elif any(i.status == "unverified" for i in members):
                marker.mark(
                    r, "copied", "unverified: no source ETag stamped at the destination"
                )
            elif r.status != "copied":
                marker.mark(r, "copied")

        def on_item(item: engine.Item, error: Exception | None) -> None:
            k = (
                item.source.area,
                _row_prefix(areas[item.source.area], item.source.key),
            )
            if k not in remaining:
                return
            if error is not None:
                errors[k].append(f"{item.source.key}: {error}")
            else:
                result.objects_copied += 1
                result.bytes_copied += item.source.size
            remaining[k] -= 1
            if remaining[k] == 0:
                r = row_of[k]
                if errors[k]:
                    marker.mark(r, "failed", "; ".join(errors[k])[:2000])
                    result.failures.append(f"{r.source_prefix}: {errors[k][0]}")
                else:
                    marker.mark(r, "copied")

        copyable = [
            i for k, members in items.items() if k in remaining for i in members
        ]
        engine.execute(
            source,
            dest,
            areas,
            copyable,
            workers=workers,
            part_size_mb=part_size_mb,
            threads_per_file=threads_per_file,
            on_item=on_item,
        )
        # A failed file holds its folder's marker back, which then never finishes.
        for k, left in remaining.items():
            if left:
                r = row_of[k]
                why = "; ".join(errors[k])[:2000] or "incomplete"
                marker.mark(r, "failed", why)
                result.failures.append(f"{r.source_prefix}: {why}")
    return result


def show(key: str | None = None) -> str:
    """The manifest's totals, by area and status."""
    lines = [f"{'area':<14} {'status':<9} {'rows':>7} {'objects':>9} {'size':>10}"]
    for t in manifest.totals(key=key):
        lines.append(
            f"{t.area:<14} {t.status:<9} {t.rows:>7} {t.objects:>9} {engine._size(t.bytes):>10}"
        )
    return "\n".join(lines)

"""Reporting what's in the publishing stores as partitions and materializations of the product
assets. Shared by the jobs, the mirror sensor and the grid job."""

from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field

from dagster import (
    AddDynamicPartitionsRequest,
    AssetKey,
    AssetMaterialization,
    DagsterInstance,
)
from dcpy.lifecycle.builds.artifacts.listing import ProductArtifacts

from . import assets


@dataclass(frozen=True)
class Partition:
    """One partition of one asset, and the partitions definition it's in."""

    asset: AssetKey
    partitions_def: str
    key: str
    metadata: Mapping = field(default_factory=dict, compare=False, hash=False)


def is_partition_key(key: str) -> bool:
    """Dagster refuses dynamic keys with these, or with control characters."""
    return key.isprintable() and "..." not in key and not any(c in key for c in ",[]")


def build(product: str, build_id: str, **metadata) -> Partition:
    return Partition(
        assets.asset_key(product, assets.BUILDS),
        assets.partitions_def_name(product, assets.BUILDS),
        build_id,
        metadata,
    )


def draft(product: str, version: str, revision: str, **metadata) -> Partition:
    return Partition(
        assets.asset_key(product, assets.DRAFTS),
        assets.partitions_def_name(product, assets.DRAFTS),
        assets.draft_partition(version, revision),
        metadata,
    )


def published(product: str, version: str, **metadata) -> Partition:
    return Partition(
        assets.asset_key(product, assets.PUBLISHED),
        assets.partitions_def_name(product, assets.PUBLISHED),
        version,
        metadata,
    )


def packaged(product: str, dataset: str, version: str, **metadata) -> Partition:
    return Partition(
        assets.package_key(product, dataset),
        assets.partitions_def_name(product, assets.PUBLISHED),
        version,
        metadata,
    )


def distributed(
    product: str, dataset: str, destination: str, version: str, **metadata
) -> Partition:
    return Partition(
        assets.destination_key(product, dataset, destination),
        assets.partitions_def_name(product, assets.PUBLISHED),
        version,
        metadata,
    )


def listed(artifacts: ProductArtifacts) -> list[Partition]:
    """Everything a product has in the stores, as partitions."""
    p = artifacts.product
    return [
        *(build(p, b) for b in artifacts.builds),
        *(draft(p, v, r) for v, r in artifacts.drafts),
        *(published(p, v) for v in artifacts.published),
        *(packaged(p, ds, v) for v, ds in artifacts.packages),
        *(distributed(p, ds, dest, v) for v, ds, dest in artifacts.receipts),
    ]


def unreported(
    instance: DagsterInstance, partitions: Iterable[Partition]
) -> tuple[list[Partition], list[Partition]]:
    """The partitions their asset has no materialization for, and those skipped for not
    being valid partition keys."""
    new: list[Partition] = []
    skipped: list[Partition] = []
    materialized: dict[AssetKey, set[str]] = {}
    for p in partitions:
        if not is_partition_key(p.key):
            skipped.append(p)
            continue
        if p.asset not in materialized:
            materialized[p.asset] = set(instance.get_materialized_partitions(p.asset))
        if p.key not in materialized[p.asset]:
            new.append(p)
    return new, skipped


def partition_requests(
    instance: DagsterInstance, keys: Mapping[str, Iterable[str]]
) -> list[AddDynamicPartitionsRequest]:
    """Requests adding {partitions def: keys} that aren't partition keys yet."""
    requests = []
    for name, wanted in sorted(keys.items()):
        existing = set(instance.get_dynamic_partitions(name))
        if new := sorted(set(wanted) - existing):
            requests.append(
                AddDynamicPartitionsRequest(
                    partitions_def_name=name, partition_keys=new
                )
            )
    return requests


def keys_by_def(partitions: Iterable[Partition]) -> dict[str, set[str]]:
    by_def: dict[str, set[str]] = {}
    for p in partitions:
        by_def.setdefault(p.partitions_def, set()).add(p.key)
    return by_def


def add_partitions(
    instance: DagsterInstance, keys: Mapping[str, Iterable[str]]
) -> None:
    for r in partition_requests(instance, keys):
        instance.add_dynamic_partitions(r.partitions_def_name, list(r.partition_keys))


def materialization(p: Partition, **metadata) -> AssetMaterialization:
    return AssetMaterialization(
        asset_key=p.asset, partition=p.key, metadata={**p.metadata, **metadata}
    )


def report(context, partitions: Iterable[Partition], **metadata) -> None:
    """From a run: add the partitions, then log their materializations."""
    partitions = list(partitions)
    add_partitions(context.instance, keys_by_def(partitions))
    for p in partitions:
        context.log_event(materialization(p, run_id=context.run_id, **metadata))

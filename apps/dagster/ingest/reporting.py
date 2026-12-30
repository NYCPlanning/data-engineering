"""Reporting archived versions as partitions of the dataset assets. Shared by the ingest job and
the mirror sensor."""

from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from datetime import datetime

from dagster import (
    AddDynamicPartitionsRequest,
    AssetMaterialization,
    DagsterInstance,
)

from .assets import asset_key, partitions_def_name


@dataclass(frozen=True)
class Archive:
    dataset: str
    version: str
    archived_at: datetime | None = None


def is_partition_key(version: str) -> bool:
    """Dagster refuses dynamic keys with these, or with control characters."""
    return (
        version.isprintable()
        and "..." not in version
        and not any(c in version for c in ",[]")
    )


def unreported(
    instance: DagsterInstance,
    archived: Mapping[str, Mapping[str, datetime | None]],
) -> tuple[list[Archive], list[str]]:
    """The archives in {dataset: {version: archived at}} that their asset has no
    materialization for, and the versions skipped for not being valid partition keys."""
    new: list[Archive] = []
    skipped: list[str] = []
    for dataset, versions in sorted(archived.items()):
        if not versions:
            continue
        materialized = instance.get_materialized_partitions(asset_key(dataset))
        for version, archived_at in sorted(versions.items()):
            if not is_partition_key(version):
                skipped.append(f"{dataset}/{version}")
            elif version not in materialized:
                new.append(Archive(dataset, version, archived_at))
    return new, skipped


def partition_requests(
    instance: DagsterInstance, archives: Iterable[Archive]
) -> list[AddDynamicPartitionsRequest]:
    """Requests adding the archives' versions that aren't partition keys yet, one per
    partitions definition: a dependency family's datasets share one, so a version they have in
    common is added once."""
    by_name: dict[str, set[str]] = {}
    for a in archives:
        by_name.setdefault(partitions_def_name(a.dataset), set()).add(a.version)
    requests = []
    for name, versions in sorted(by_name.items()):
        existing = set(instance.get_dynamic_partitions(name))
        if new := sorted(versions - existing):
            requests.append(
                AddDynamicPartitionsRequest(
                    partitions_def_name=name, partition_keys=new
                )
            )
    return requests


def add_partitions(instance: DagsterInstance, archives: Iterable[Archive]) -> None:
    for r in partition_requests(instance, archives):
        instance.add_dynamic_partitions(r.partitions_def_name, list(r.partition_keys))


def materialization(archive: Archive, **metadata) -> AssetMaterialization:
    return AssetMaterialization(
        asset_key=asset_key(archive.dataset),
        partition=archive.version,
        metadata={
            "version": archive.version,
            **(
                {"archived_at": archive.archived_at.isoformat()}
                if archive.archived_at
                else {}
            ),
            **metadata,
        },
    )

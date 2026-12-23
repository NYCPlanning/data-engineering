"""Distribute a dataset package to any registered storage connector.

A `type: storage` destination names the connector and a target path in its `custom` block
(see `dcpy.product_metadata.models.metadata.product.StorageDestination`):

    destinations:
      - id: blob
        type: storage
        custom:
          connector: my.storage.connector
          path: "{product}/{version}/{dataset}"   # the default
        files:                                    # optional
          - id: primary_csv

Files listed on the destination are written flat under the path, by their destination
filename, each read from where the package has it (dcpy.lifecycle.package_layout). With no files listed, the whole package folder is written under the path, keeping
its layout.

`metadata_only` writes only metadata files: those with `is_metadata: true` when files are
listed, otherwise the package's `attachments/` folder and its top-level files (e.g.
`metadata.yml`). `publish` does nothing: plain storage has no draft/publish step.
"""

from dataclasses import dataclass
from pathlib import Path

import dcpy.product_metadata.models.metadata.product as md
from dcpy.connectors.registry import ConnectorRegistry, Push
from dcpy.lifecycle import package_layout
from dcpy.utils.logging import logger

PACKAGE_METADATA_FOLDER = package_layout.ATTACHMENTS


@dataclass(frozen=True)
class PackageFile:
    source: Path
    name: str  # path under the destination's folder
    is_metadata: bool


def _listed_files(
    metadata: md.Metadata, destination_id: str, package_path: Path
) -> list[PackageFile]:
    files = []
    file_ids = metadata.get_file_ids()
    zips = {p.id: p for p in metadata.assembly}
    for dest_file in metadata.get_destination(destination_id).files:
        if dest_file.id in file_ids:
            file = metadata.get_file_and_overrides(dest_file.id).file
            dest_md = metadata.calculate_destination_metadata(
                file_id=dest_file.id, destination_id=destination_id
            )
            files.append(
                PackageFile(
                    source=package_layout.file_path(package_path, file),
                    name=dest_md.file.filename,
                    is_metadata=bool(file.is_metadata),
                )
            )
        elif dest_file.id in zips:
            filename = zips[dest_file.id].filename
            files.append(
                PackageFile(
                    source=package_path / "zip_files" / filename,
                    name=filename,
                    is_metadata=False,
                )
            )
        else:
            raise ValueError(
                f"destination {destination_id} references undefined file {dest_file.id}"
            )
    return files


def _whole_package(package_path: Path) -> list[PackageFile]:
    files = []
    for path in sorted(p for p in package_path.rglob("*") if p.is_file()):
        rel = path.relative_to(package_path)
        files.append(
            PackageFile(
                source=path,
                name=rel.as_posix(),
                is_metadata=len(rel.parts) == 1
                or rel.parts[0] == PACKAGE_METADATA_FOLDER,
            )
        )
    return files


def package_files(
    metadata: md.Metadata,
    destination_id: str,
    package_path: Path,
    *,
    metadata_only: bool = False,
) -> list[PackageFile]:
    """The files a storage destination writes, checked to exist."""
    if metadata.get_destination(destination_id).files:
        files = _listed_files(metadata, destination_id, package_path)
    else:
        files = _whole_package(package_path)
    if metadata_only:
        files = [f for f in files if f.is_metadata]
    missing = [str(f.source) for f in files if not f.source.is_file()]
    if missing:
        raise FileNotFoundError(f"Not in the package: {missing}")
    names = [f.name for f in files]
    if len(set(names)) != len(names):
        raise ValueError(f"Two files would be written to the same name: {names}")
    return files


def push(
    *,
    connectors: ConnectorRegistry,
    metadata: md.Metadata,
    product: str,
    dataset: str,
    destination_id: str,
    version: str,
    package_path: Path,
    publish: bool = False,
    metadata_only: bool = False,
) -> dict:
    """Write a dataset package's files through the destination's storage connector.

    Returns the connector name and the keys written."""
    dest = metadata.get_destination(destination_id)
    config = md.StorageDestination.from_destination(dest)
    connector = connectors[config.connector, Push]
    folder = config.render_path(
        product=product,
        dataset=dataset,
        version=version,
        destination_id=destination_id,
    )
    files = package_files(
        metadata, destination_id, package_path, metadata_only=metadata_only
    )
    if publish:
        logger.info(f"{destination_id}: publish has no effect on a storage destination")

    keys = []
    for f in files:
        key = f"{folder}/{f.name}"
        logger.info(f"Writing {f.source} to {config.connector}: {key}")
        connector.push(key=key, filepath=f.source, overwrite=True)
        keys.append(key)
    return {"connector": config.connector, "keys": keys}

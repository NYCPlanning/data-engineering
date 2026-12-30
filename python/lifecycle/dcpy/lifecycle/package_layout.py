"""A dataset package's layout, and where a product-metadata file is in one.

A dataset package is one folder: ``dataset_files/``, ``attachments/``, and
``packaged_metadata.yml`` (the dataset's product metadata as it was when packaged).

A product-metadata file is found by its ``file_id``. The build's package stage records the
path of every file it matched in ``packaged_metadata.yml``'s
``custom.package_files: {file_id: path}`` (dcpy.lifecycle.builds.packaging), since a package
entry may write a matched file under its own name (e.g. CSCL's ``nyclion_26d.zip`` for
``lion_gdb``, product metadata's ``nyclion.gdb.zip``). A file it doesn't list, or a package
without the mapping (one made from BYTES), is at its product-metadata filename:
``attachments/`` for an ``is_metadata`` file, else ``dataset_files/``."""

from pathlib import Path

import yaml

DATASET_FILES = "dataset_files"
ATTACHMENTS = "attachments"
PACKAGED_METADATA = "packaged_metadata.yml"
PACKAGE_FILES_KEY = "package_files"  # in packaged_metadata.yml's `custom`


def packaged_paths(package_path: Path) -> dict[str, str]:
    """{file_id: path in the package} as the package stage recorded it; empty when the
    package records none."""
    md_path = package_path / PACKAGED_METADATA
    if not md_path.is_file():
        return {}
    md = yaml.safe_load(md_path.read_text()) or {}
    return dict((md.get("custom") or {}).get(PACKAGE_FILES_KEY) or {})


def default_path(file) -> str:
    """Where a product-metadata file (dcpy.product_metadata ``File``) is in a package that
    doesn't record it: by its filename."""
    folder = ATTACHMENTS if file.is_metadata else DATASET_FILES
    return f"{folder}/{file.filename}"


def file_path(package_path: Path, file) -> Path:
    """The path of a product-metadata file (``File``: its ``id``, ``filename``,
    ``is_metadata``) in the dataset package at ``package_path``."""
    recorded = packaged_paths(package_path).get(file.id)
    return package_path / (recorded or default_path(file))

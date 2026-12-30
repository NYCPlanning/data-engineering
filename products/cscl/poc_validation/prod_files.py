"""GR's delivery for each release: the legacy pipeline's outputs and its ETL Working GDB, as
GR hands them over, in cscl_etl/<version>/ (lowercase version, e.g. 26d) of the private
datasets store (edm.private: the recipes bucket's inbox on Azure)."""

from pathlib import Path

from dcpy.lifecycle.connector_registry import connectors
from dcpy.lifecycle.stores.connectors import EdmConnector

SOURCE = "edm.private"
KEY = "cscl_etl"


def _store() -> EdmConnector:
    return connectors[SOURCE, EdmConnector]


def location(version: str) -> str:
    return f"{SOURCE}:{KEY}/{version}/"


def list_files(version: str) -> set[str]:
    """The files directly in a release's delivery (not those inside a .gdb folder)."""
    prefix = f"{KEY}/{version}/"
    keys = _store().storage.list_files(prefix)
    return {k[len(prefix) :] for k, _ in keys if "/" not in k[len(prefix) :]} - {""}


def download(version: str, file_name: str, local_folder: Path) -> Path:
    """Download one file of a release's delivery into `local_folder`."""
    local_folder.mkdir(parents=True, exist_ok=True)
    return _store().pull(
        key=KEY, version=version, destination_path=local_folder, filepath=file_name
    )["path"]


def read_bytes(version: str, file_name: str) -> bytes:
    return _store().storage.read_bytes(f"{KEY}/{version}/{file_name}")

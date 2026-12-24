"""Where an ingest stage's output is: `{id}/{version}/` in an ingest datastore, by registry name.

Extract pushes the source's raw file to the raw store (`{template id}/{run timestamp}/`), and
transform pushes each dataset to the datasets store (`{dataset id}/{version}/`), each with its
receipt, `config.json`, beside it. A stage returns the location it wrote, and the next pulls it.

A run that doesn't push (IngestRequest.push off) archives nothing: its output stays in the
stage's folder on this machine, and its location names that folder instead of a connector.

Pushes and pulls are cached on this machine, as the builds store's stages are
(stores.connectors): a push hard-links the pushed files into `store_cache/` in the lifecycle data
dir, and a pull of a location that isn't cached downloads it there. So transform's pull of what
extract pushed reads nothing from the store. A pulled folder is read-only. Under an
orchestrator the data dir is the run's, so the cache goes with the run.

A stage with nothing to do (the version is archived already) returns an `empty` location.
"""

import tempfile
from pathlib import Path

from pydantic import BaseModel

from dcpy.connectors.ingest_datastore import Connector as IngestDatastore
from dcpy.connectors.ingest_datastore import config_filename
from dcpy.lifecycle import config as lifecycle_config
from dcpy.utils.logging import logger

# Each output's receipt, beside it: the raw store's and the datasets store's config.json.
RECEIPT = config_filename


class ArchiveLocation(BaseModel, frozen=True, extra="forbid"):
    # The ingest datastore's registry name; None for an output that isn't archived.
    connector: str | None = None
    id: str  # the dataset's id; in the raw store, the template's
    version: str  # in the raw store, the run's timestamp
    # The output's folder on this machine, for one that isn't archived.
    folder: str | None = None
    # Nothing was written: the stage had nothing to do (its receipt says why).
    empty: bool = False

    @property
    def key(self) -> str:
        return f"{self.id}/{self.version}"

    @property
    def archived(self) -> bool:
        return self.connector is not None and not self.empty

    def __str__(self) -> str:
        where = self.connector or f"local {self.folder}"
        return f"{where}:{self.key}{' (empty)' if self.empty else ''}"


def archive(connector: str, id: str, version: str) -> ArchiveLocation:
    return ArchiveLocation(connector=connector, id=id, version=version)


def local(folder: Path, id: str, version: str) -> ArchiveLocation:
    """An output left in `folder`, not archived."""
    return ArchiveLocation(id=id, version=version, folder=str(folder))


def empty(id: str, version: str = "") -> ArchiveLocation:
    return ArchiveLocation(id=id, version=version, empty=True)


def datastore(name: str) -> IngestDatastore:
    from dcpy.lifecycle.connector_registry import connectors

    return connectors[name, IngestDatastore]


def exists(location: ArchiveLocation) -> bool:
    """Whether the version is in the store. Always true for a local output."""
    if location.connector is None:
        return location.folder is not None and Path(location.folder).is_dir()
    return datastore(location.connector).version_exists(location.id, location.version)


def cache_path(location: ArchiveLocation) -> Path:
    """Where the location's cached copy is, whether or not it's there."""
    assert location.connector
    return (
        Path(lifecycle_config.CONF["local_data_path"])
        / "store_cache"
        / location.connector
        / location.id
        / location.version
    )


def push(
    location: ArchiveLocation,
    folder: Path,
    filename: str,
    receipt: BaseModel,
    *,
    overwrite: bool = False,
) -> ArchiveLocation:
    """Push `folder/filename` to `location`, its receipt (written beside it) as config.json,
    and cache both. Returns the location."""
    from dcpy.lifecycle.stores.connectors import cache_folder, link_tree

    if location.connector is None or location.empty:
        raise ValueError(f"Nothing to push to at {location}")
    store = datastore(location.connector)
    logger.info(f"Archiving {filename} to {location}")
    store.push(
        location.id,
        version=location.version,
        filepath=folder / filename,
        config=receipt,
        overwrite=overwrite,
    )
    cache_folder(
        cache_path(location),
        lambda tmp: link_tree(folder, tmp, only={filename, RECEIPT}),
    )
    return location


def pull(location: ArchiveLocation) -> Path:
    """The location's folder, local and read-only: the output's own folder when it isn't
    archived, else the cached copy, downloaded first when this machine hasn't pushed or pulled
    it."""
    from dcpy.lifecycle.stores.connectors import cache_folder, cache_marker

    if location.empty:
        return Path(tempfile.mkdtemp(prefix=f"empty-{location.id}-"))
    if location.connector is None:
        assert location.folder, f"{location} has neither a connector nor a folder"
        return Path(location.folder)
    cached = cache_path(location)
    if cache_marker(cached).exists():
        logger.info(f"Using cached {location}: {cached}")
        return cached
    store = datastore(location.connector)
    if not store.version_exists(location.id, location.version):
        raise FileNotFoundError(f"Nothing at {location}")

    def download(tmp: Path) -> None:
        store.storage.pull(location.key, tmp)

    cache_folder(cached, download)
    return cached

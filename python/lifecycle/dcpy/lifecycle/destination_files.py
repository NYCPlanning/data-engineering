"""Pulling a product-metadata file back from a destination it's published to: packaging from
BYTES (dcpy.lifecycle.package.assemble), and a product made elsewhere read from where it's
published (ProductFilesConnector, a recipe input's source).

A destination file entry names one product-metadata file. Its ``custom`` is passed to the
destination's connector (all but the keys below), with ``file_id`` defaulting to the entry's
id: the connector's own name for the file it serves (e.g. BYTES's site map).

When the destination serves the file inside another (GIS posts a csv zipped, or several
shapefiles in one zip), the entry says where in it:

- ``unzip: <path>``: the file is that member of the zip, e.g. ``colp_26v1.csv``.
- ``shapefile_layer: <name>``: the file is that layer of a zip of shapefiles, zipped on its own
  (``<name>.shp``, ``.dbf``, ...).

Entries sharing a connector file pull it once (``Pulled``)."""

import os
import shutil
import tempfile
import zipfile
from pathlib import Path

import dcpy.product_metadata.models.metadata.product as md
from dcpy.connectors.registry import VersionedConnector
from dcpy.utils.logging import logger

KEY = "key"
UNZIP = "unzip"
SHAPEFILE_LAYER = "shapefile_layer"
_NOT_CONNECTOR_ARGS = {KEY, UNZIP, SHAPEFILE_LAYER}

# Files packaging writes itself (dcpy.lifecycle.builds.packaging): never pulled or handed over
GENERATED_FILE_TYPES = {"oti_data_dictionary"}

SHAPEFILE_SUFFIXES = {"shx", "shp.xml", "shp", "sbx", "sbn", "prj", "dbf", "cpg"}


def connector_args(dest_file: md.DestinationFile) -> dict:
    """The connector's kwargs for a destination file: its `custom`, less the keys that say
    where the file is in what the connector serves, with `file_id` defaulting to its id."""
    args = {k: v for k, v in dest_file.custom.items() if k not in _NOT_CONNECTOR_ARGS}
    args.setdefault("file_id", dest_file.id)
    return args


def is_contained(dest_file: md.DestinationFile) -> bool:
    """Whether the destination serves the file inside another."""
    return UNZIP in dest_file.custom or SHAPEFILE_LAYER in dest_file.custom


def _zip_member(zf: zipfile.ZipFile, name: str) -> str:
    """The member at `name`, or (zipped with a top folder) the one member ending in it."""
    names = [n for n in zf.namelist() if not n.endswith("/")]
    if name in names:
        return name
    found = [n for n in names if n.endswith(f"/{name}")]
    if len(found) != 1:
        raise FileNotFoundError(f"No single {name} in {zf.filename}: {names}")
    return found[0]


def unzip_member(zip_path: Path, member: str, out_path: Path) -> Path:
    with zipfile.ZipFile(zip_path) as zf:
        name = _zip_member(zf, member)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        with zf.open(name) as src, open(out_path, "wb") as dst:
            shutil.copyfileobj(src, dst)
    return out_path


def zip_shapefile_layer(zip_path: Path, layer: str, out_path: Path) -> Path:
    """Zip the files of shapefile `layer` (`<layer>.shp`, ...) from a zip of shapefiles into
    `out_path`, at its root."""
    with tempfile.TemporaryDirectory() as tmp:
        unpacked = Path(tmp) / "unpacked"
        shutil.unpack_archive(zip_path, unpacked, format="zip")
        # Zipped with a top folder
        contents = os.listdir(unpacked)
        if len(contents) == 1 and (unpacked / contents[0]).is_dir():
            unpacked = unpacked / contents[0]

        layer_dir = Path(tmp) / layer
        layer_dir.mkdir()
        for fname in os.listdir(unpacked):
            stem, _, suffix = fname.partition(".")
            if stem == layer and suffix in SHAPEFILE_SUFFIXES:
                shutil.copy2(unpacked / fname, layer_dir / fname)
        if not any(layer_dir.iterdir()):
            raise FileNotFoundError(f"No shapefile layer {layer} in {zip_path}")

        out_path.parent.mkdir(parents=True, exist_ok=True)
        logger.info(f"Zipping shapefile layer {layer} of {zip_path} -> {out_path}")
        archive = shutil.make_archive(
            str(Path(tmp) / "layer"), format="zip", root_dir=layer_dir
        )
        shutil.move(archive, out_path)
    return out_path


def extract(dest_file: md.DestinationFile, pulled: Path, out_path: Path) -> Path:
    """Write the destination file to `out_path` from `pulled`, what the connector served."""
    if UNZIP in dest_file.custom:
        return unzip_member(pulled, dest_file.custom[UNZIP], out_path)
    if SHAPEFILE_LAYER in dest_file.custom:
        return zip_shapefile_layer(pulled, dest_file.custom[SHAPEFILE_LAYER], out_path)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    shutil.copy2(pulled, out_path)
    return out_path


class Pulled:
    """What a connector served, pulled once per (key, connector args) into a temporary
    directory. Use as a context manager."""

    def __init__(self):
        self._tmp = tempfile.TemporaryDirectory()
        self._pulled: dict[str, Path] = {}

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self._tmp.cleanup()

    def get(self, key: str, args: dict, pull) -> Path:
        """The file `pull(destination_dir)` pulls (it returns the pulled path), pulled the
        first time this key and args are asked for."""
        cache_key = repr((key, sorted(args.items(), key=lambda kv: kv[0])))
        if cache_key not in self._pulled:
            folder = Path(self._tmp.name) / str(len(self._pulled))
            folder.mkdir()
            self._pulled[cache_key] = Path(pull(folder))
        return self._pulled[cache_key]


def _destination(dataset_md, destination_id: str):
    return next((d for d in dataset_md.destinations if d.id == destination_id), None)


def pull_product(product: str, destination_id: str, version: str, out: Path) -> int:
    """Each dataset's files at destination `destination_id` into `out/{dataset}/{filename}`,
    named as product metadata names the file, the way a product made elsewhere is uploaded to
    us. Returns how many files it pulled; raises when no dataset has the destination."""
    from dcpy.lifecycle import product_metadata
    from dcpy.lifecycle.connector_registry import connectors

    product_md = product_metadata.load(version=version).product(product)
    pulled = 0
    for dataset_id in product_md.metadata.datasets:
        dataset = product_md.dataset(dataset_id)
        destination = _destination(dataset, destination_id)
        if destination is None:
            logger.info(f"{product}.{dataset_id} has no destination {destination_id}")
            continue
        conn = connectors[destination.type]
        if not isinstance(conn, VersionedConnector):
            raise TypeError(f"{destination.type} isn't versioned: can't pull {version}")
        with Pulled() as served:
            for f in destination.files:
                md_file = dataset.get_file_and_overrides(f.id).file
                if md_file.type in GENERATED_FILE_TYPES:
                    continue
                filename = md_file.filename
                path = out / dataset_id / filename
                path.parent.mkdir(parents=True, exist_ok=True)
                args = connector_args(f)
                key = f.custom.get(KEY, f"{product}.{dataset_id}")

                def pull(to: Path, key=key, args=args) -> Path:
                    return conn.pull_versioned(
                        key=key, version=version, destination_path=to, **args
                    )["path"]

                if is_contained(f):
                    extract(f, served.get(key, args, pull), path)
                else:
                    pull(path)
                pulled += 1
    if not pulled:
        raise ValueError(f"No dataset of {product} has destination {destination_id}")
    logger.info(f"Pulled {pulled} file(s) of {product} {version} from {destination_id}")
    return pulled


class ProductFilesConnector(VersionedConnector):
    """A product's files at one of its product-metadata destinations (e.g. BYTES), keyed by
    product: pulls `{dataset}/{filename}` for every dataset published there (pull_product), so
    a recipe input can read a product made elsewhere from where it's published before it's
    uploaded to us. Its versions are the destination's for the product's first dataset there.
    Read only."""

    conn_type: str
    destination: str

    def _versioned_key(self, product: str) -> tuple[VersionedConnector, str]:
        from dcpy.lifecycle import product_metadata
        from dcpy.lifecycle.connector_registry import connectors

        product_md = product_metadata.load().product(product)
        for dataset_id in product_md.metadata.datasets:
            destination = _destination(product_md.dataset(dataset_id), self.destination)
            if destination is None:
                continue
            conn = connectors[destination.type]
            if not isinstance(conn, VersionedConnector):
                raise TypeError(f"{destination.type} isn't versioned")
            keys = [f.custom[KEY] for f in destination.files if KEY in f.custom]
            return conn, keys[0] if keys else f"{product}.{dataset_id}"
        raise ValueError(f"No dataset of {product} has destination {self.destination}")

    def pull_versioned(
        self, key: str, version: str, destination_path: Path, **kwargs
    ) -> dict:
        destination_path.mkdir(parents=True, exist_ok=True)
        pull_product(key, self.destination, version, destination_path)
        return {"path": destination_path}

    def push_versioned(self, key: str, version: str, **kwargs) -> dict:
        raise NotImplementedError(f"{self.conn_type} is read only")

    def list_versions(self, key: str, *, sort_desc: bool = True, **kwargs) -> list[str]:
        conn, versioned_key = self._versioned_key(key)
        return conn.list_versions(versioned_key, sort_desc=sort_desc)

    def get_latest_version(self, key: str, **kwargs) -> str:
        conn, versioned_key = self._versioned_key(key)
        return conn.get_latest_version(versioned_key)

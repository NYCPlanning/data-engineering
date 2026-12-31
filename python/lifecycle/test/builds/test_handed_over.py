"""builds.handed_over: a product made elsewhere, built from what's handed over like any other
product, published with no review, and the recipe written for it from product metadata. MIH is
built end to end from an upload in a private store on the local filesystem, and from BYTES
(faked) with its own recipe."""

import json
from collections.abc import Iterator
from pathlib import Path
from unittest.mock import MagicMock

import pytest
import yaml

from dcpy.configuration import PRODUCTS_DIR
from dcpy.connectors.hybrid_pathed_storage import PathedStorageConnector, StorageType
from dcpy.connectors.ingest_datastore import DatasetType
from dcpy.connectors.registry import VersionedConnector
from dcpy.lifecycle import config as lifecycle_config
from dcpy.lifecycle import connector_registry, destination_files, product_metadata
from dcpy.lifecycle.builds import handed_over, run
from dcpy.lifecycle.builds.artifacts import published as published_artifacts
from dcpy.lifecycle.builds.models import (
    ImportedDataset,
    InputDatasetDestination,
    LoadResult,
    Recipe,
)
from dcpy.lifecycle.launch import BuildRequest
from dcpy.lifecycle.stores import connectors

MIH = "mandatory_inclusionary_housing"
VERSION = "20261201"
BUILDS = "edm.publishing.builds"
PUBLISHED = "edm.publishing.published"
PRIVATE = "edm.private"


def _storage(conn_type: str, root: Path) -> PathedStorageConnector:
    return PathedStorageConnector.from_storage_kwargs(
        conn_type=conn_type,
        storage_backend=StorageType.LOCAL,
        local_dir=root,
        _mkdir=True,
    )


@pytest.fixture
def stores(tmp_path, monkeypatch) -> Iterator[tuple[Path, Path]]:
    """The private store uploads go to, and the builds store, both folders. Returns where
    uploads and builds are in them."""
    for var in ("BUILD_ENV_OUTPUT_DIR", "BUILD_ENV_ROOT_DIR", "BUILD_ENGINE_DB"):
        monkeypatch.delenv(var, raising=False)
    monkeypatch.setitem(
        lifecycle_config.CONF, "local_data_path", str(tmp_path / "data")
    )
    private = connectors.create_private_connector(
        storage=_storage(PRIVATE, tmp_path / "inbox"), conn_type=PRIVATE
    )
    builds = connectors.create_builds_connector(
        conn_type=BUILDS, storage=_storage(BUILDS, tmp_path / "store")
    )
    published = connectors.create_published_connector(
        conn_type=PUBLISHED, storage=_storage(PUBLISHED, tmp_path / "store")
    )
    for conn in (private, builds, published):
        connector_registry.connectors.register(conn, conn_type=conn.conn_type)
    monkeypatch.setenv("DCPY_BUILDS_CONNECTOR", BUILDS)
    yield tmp_path / "inbox", tmp_path / "store" / "builds"
    connector_registry.reload()


def _upload(inbox: Path, product: str, version: str, files: dict[str, str]) -> None:
    for path, body in files.items():
        target = inbox / product / version / path
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(body)


def _files(folder: Path) -> dict[str, str]:
    return {
        str(p.relative_to(folder)): p.read_text()
        for p in folder.rglob("*")
        if p.is_file()
    }


MIH_UPLOAD = {
    f"{MIH}/nycmih.zip": "a zipped shapefile",
    f"{MIH}/nycmih_metadata.pdf": "a pdf",
}


@pytest.fixture
def inbox_recipe(tmp_path) -> Path:
    """MIH's recipe as written for an upload to the private store. Returns the products dir."""
    products_dir = tmp_path / "products"
    (products_dir / MIH).mkdir(parents=True)
    (products_dir / MIH / "recipe.yml").write_text(handed_over.recipe(MIH, PRIVATE))
    return products_dir


def _build(products_dir: Path, **request) -> run.Built:
    planned = run.plan(BuildRequest(product=MIH, **request), products_dir=products_dir)
    loaded = run.load(planned.location, products_dir=products_dir)
    return run.transform(planned.location, loaded, products_dir=products_dir)


@pytest.mark.parametrize("version", [VERSION, None], ids=["launched", "freshest"])
def test_mih_is_built_from_its_upload(stores, inbox_recipe, version):
    inbox, builds = stores
    _upload(inbox, MIH, "20260101", {f"{MIH}/nycmih.zip": "an older upload"})
    _upload(inbox, MIH, VERSION, MIH_UPLOAD)

    built = _build(inbox_recipe, version=version)
    assert built.metadata.version == VERSION
    packaged = run.package(built.location, products_dir=inbox_recipe)

    build_id = built.location.build_id
    output = _files(builds / MIH / build_id / "build")
    assert {k: output[k] for k in MIH_UPLOAD} == MIH_UPLOAD
    package = builds / MIH / build_id / "package" / MIH
    assert _files(package / "dataset_files") == {"nycmih.zip": "a zipped shapefile"}
    assert _files(package / "attachments") == {"nycmih_metadata.pdf": "a pdf"}
    packaged_md = yaml.safe_load((package / "packaged_metadata.yml").read_text())
    assert packaged_md["custom"]["package_files"] == {
        "primary_shapefile": "dataset_files/nycmih.zip",
        "nycmih_metadata.pdf": "attachments/nycmih_metadata.pdf",
    }
    assert set(packaged.datasets) == {MIH}


def test_a_launched_version_reads_that_upload(stores, inbox_recipe):
    """The input is pinned to the build's version, not the freshest upload."""
    inbox, builds = stores
    _upload(inbox, MIH, "20260101", {f"{MIH}/nycmih.zip": "an older upload"})
    _upload(inbox, MIH, VERSION, MIH_UPLOAD)
    built = _build(inbox_recipe, version="20260101")
    output = _files(builds / MIH / built.location.build_id / "build")
    assert output[f"{MIH}/nycmih.zip"] == "an older upload"


def test_a_missing_file_fails_the_package(stores, inbox_recipe):
    inbox, _ = stores
    _upload(inbox, MIH, VERSION, {f"{MIH}/nycmih.zip": "no pdf"})
    built = _build(inbox_recipe, version=VERSION)
    with pytest.raises(FileNotFoundError):
        run.package(built.location, products_dir=inbox_recipe)


def test_mih_is_built_from_bytes_and_published(stores, monkeypatch):
    """MIH's own recipe: its input pulled through bytes.products, then published with no
    draft, BYTES's release its approval; a second build of the version is its next patch."""
    pulled = []

    def pull_product(product, destination, version, out):
        pulled.append((product, destination, version))
        for path, body in MIH_UPLOAD.items():
            (out / path).parent.mkdir(parents=True, exist_ok=True)
            (out / path).write_text(body)
        return len(MIH_UPLOAD)

    monkeypatch.setattr(destination_files, "pull_product", pull_product)
    connector_registry.connectors.register(
        destination_files.ProductFilesConnector(
            conn_type="bytes.products", destination="bytes"
        ),
        conn_type="bytes.products",
    )
    built = _build(PRODUCTS_DIR, version=VERSION)
    run.package(built.location)
    assert pulled == [(MIH, "bytes", VERSION)]

    key = run.publish_build(built.location)
    assert key.version == VERSION
    published = published_artifacts.get_metadata(MIH, VERSION)
    assert published.build_id == built.location.build_id
    assert published.approval.approver == "bytes.products"
    assert published.approval.link == f"bytes.products:{MIH}/{VERSION}"
    assert published.approval.revision is None

    with pytest.raises(ValueError, match="already exists"):
        run.publish_build(built.location)
    again = _build(PRODUCTS_DIR, version=VERSION)
    assert run.publish_build(again.location, is_patch=True).version == f"{VERSION}.1"


def test_a_reviewed_build_isnt_published_directly(stores, tmp_path):
    inbox, _ = stores
    products_dir = tmp_path / "reviewed"
    (products_dir / MIH).mkdir(parents=True)
    (products_dir / MIH / "recipe.yml").write_text(
        handed_over.recipe(MIH, PRIVATE, review=True)
    )
    _upload(inbox, MIH, VERSION, MIH_UPLOAD)
    built = _build(products_dir, version=VERSION)
    with pytest.raises(ValueError, match="reviewed: promote"):
        run.publish_build(built.location)


def test_the_approval_names_the_uploader(stores, monkeypatch):
    inbox, _ = stores
    _upload(inbox, MIH, VERSION, MIH_UPLOAD)
    storage = connector_registry.connectors[PRIVATE].storage
    monkeypatch.setattr(
        type(storage), "get_metadata", lambda self, key: {"uploader": "gis-person"}
    )
    recipe = Recipe.model_validate(
        {
            "name": "x",
            "product": MIH,
            "version": VERSION,
            "inputs": {
                "datasets": [{"name": MIH, "source": PRIVATE, "version": VERSION}]
            },
        }
    )
    approval = run.handover_approval(recipe)
    assert approval.approver == "gis-person"
    assert approval.link == f"{PRIVATE}:{MIH}/{VERSION}"


### copy_inputs
def _load_result(output: Path, datasets: dict[str, Path]) -> None:
    result = LoadResult(
        name="x",
        build_name="x",
        datasets={
            name: {
                "1": ImportedDataset(
                    id=name,
                    version="1",
                    file_type=DatasetType.other,
                    destination=path,
                    destination_type=InputDatasetDestination.file,
                )
            }
            for name, path in datasets.items()
        },
    )
    recipe = Recipe(name="x", product="x", version="1")
    (output / "build_metadata.json").write_text(
        json.dumps(
            {
                "version": "1",
                "timestamp": "2026-12-01T00:00:00",
                "recipe": recipe.model_dump(mode="json"),
                "load_result": result.model_dump(mode="json"),
            }
        )
    )


def test_copy_inputs(tmp_path, monkeypatch):
    output, pulled = tmp_path / "output", tmp_path / "pulled"
    output.mkdir()
    (pulled / "a" / "d").mkdir(parents=True)
    (pulled / "a" / "d" / "f.csv").write_text("1")
    (pulled / "b.txt").write_text("2")
    _load_result(output, {"a": pulled / "a", "b": pulled / "b.txt"})
    monkeypatch.setenv("BUILD_ENV_OUTPUT_DIR", str(output))

    handed_over.copy_inputs()
    assert (output / "d" / "f.csv").read_text() == "1"
    assert (output / "b.txt").read_text() == "2"
    with pytest.raises(FileExistsError, match="in the build already"):
        handed_over.copy_inputs()


### uploads
def test_uploads(stores, tmp_path):
    inbox, _ = stores
    products_dir = tmp_path / "products"
    for name, source in [("made", PRIVATE), ("built", None)]:
        (products_dir / name).mkdir(parents=True)
        datasets = [{"name": name, "source": source}] if source else []
        (products_dir / name / "recipe.yml").write_text(
            yaml.safe_dump(
                {"name": name, "product": name, "inputs": {"datasets": datasets}}
            )
        )
    _upload(inbox, "made", "2", {"d/a.csv": "", "d/b.csv": ""})
    _upload(inbox, "made", "1", {"d/a.csv": ""})
    _upload(inbox, "built", "1", {"d/a.csv": ""})
    (inbox / "made" / "stray.txt").write_text("")

    found = handed_over.uploads(products_dir)
    assert [(u.product, u.version, u.files) for u in found] == [
        ("made", "1", 1),
        ("made", "2", 2),
    ]
    assert found[1].location == f"{PRIVATE}:made/2/"


def test_upload_source(tmp_path):
    recipe = tmp_path / "recipe.yml"
    recipe.write_text(
        yaml.safe_dump(
            {
                "product": "p",
                "inputs": {
                    "dataset_defaults": {"source": "s"},
                    "datasets": [{"name": "other"}, {"name": "p"}],
                },
            }
        )
    )
    assert handed_over.upload_source(recipe) == "s"
    recipe.write_text("product: p\n")
    assert handed_over.upload_source(recipe) is None


### Recipes
def test_recipe_from_product_metadata():
    recipe = yaml.safe_load(handed_over.recipe(MIH, "bytes.products", "bytes"))
    assert recipe["inputs"]["datasets"] == [
        {
            "name": MIH,
            "source": "bytes.products",
            "file_type": "Other",
            "destination": "file",
        }
    ]
    assert recipe["version_strategy"] == {"pin_to_source_dataset": MIH}
    assert recipe["publish"] == {"review": False}
    assert recipe["package"]["files"] == [
        {
            "dataset": MIH,
            "input": f"{MIH}/nycmih.zip",
            "format": "copy",
            "file_id": "primary_shapefile",
        },
        {
            "dataset": MIH,
            "input": f"{MIH}/nycmih_metadata.pdf",
            "format": "copy",
            "file_id": "nycmih_metadata.pdf",
        },
    ]
    assert "publish" not in yaml.safe_load(handed_over.recipe(MIH, review=True))
    with pytest.raises(ValueError, match="lists files to package"):
        handed_over.recipe(MIH, destination="nowhere")


def test_checked_in_recipes_are_written_from_product_metadata():
    """The recipes in products/ are what `recipe` writes, reading BYTES: regenerate them after a
    change to product metadata (`dcpy lifecycle builds handed-over recipe --source bytes.products
    --destination bytes <product>`), or drop this product here once its recipe is edited by
    hand."""
    for path in sorted(PRODUCTS_DIR.glob("*/recipe.yml")):
        if handed_over.COPY_INPUTS not in path.read_text():
            continue
        written = handed_over.recipe(path.parent.name, "bytes.products", "bytes")
        assert path.read_text() == written, path.parent.name


### Pulling a product from a destination
@pytest.fixture
def destination(monkeypatch):
    """A versioned connector serving each file as its file_id, and product metadata with one
    dataset, `areas`, whose `bytes` destination lists one file. Returns what was pulled."""
    pulled: list[dict] = []

    def pull_versioned(key, version, destination_path, **kwargs):
        pulled.append({"key": key, "version": version, **kwargs})
        Path(destination_path).write_text(kwargs["file_id"])
        return {"path": destination_path}

    source = MagicMock(spec=VersionedConnector)
    source.conn_type = "test.bytes"
    source.pull_versioned = pull_versioned
    source.list_versions.return_value = ["2", "1"]
    connector_registry.connectors.register(source, conn_type=source.conn_type)

    file = MagicMock()
    file.file.filename = "areas.zip"
    dest = MagicMock(id="bytes", type=source.conn_type)
    dest.files = [MagicMock(id="shp", custom={"url": "u"})]
    dataset = MagicMock(destinations=[dest])
    dataset.get_file_and_overrides = lambda _: file
    org = MagicMock()
    org.product.return_value.metadata.datasets = ["areas"]
    org.product.return_value.dataset.return_value = dataset
    monkeypatch.setattr(product_metadata, "load", lambda version=None: org)
    yield pulled
    connector_registry.reload()


def test_product_files_connector(destination, tmp_path):
    conn = destination_files.ProductFilesConnector(conn_type="x", destination="bytes")
    assert conn.list_versions("made") == ["2", "1"]
    result = conn.pull("made", version="1", destination_path=tmp_path / "out")
    assert _files(result["path"]) == {"areas/areas.zip": "shp"}
    assert destination == [
        {"key": "made.areas", "version": "1", "url": "u", "file_id": "shp"}
    ]
    with pytest.raises(ValueError, match="has destination nowhere"):
        destination_files.ProductFilesConnector(
            conn_type="x", destination="nowhere"
        ).list_versions("made")
    with pytest.raises(NotImplementedError):
        conn.push("made", version="1")


def test_pull_product_without_the_destination(destination, tmp_path):
    with pytest.raises(ValueError, match="No dataset of made has destination other"):
        destination_files.pull_product("made", "other", "1", tmp_path)

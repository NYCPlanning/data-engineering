"""builds.collect: a product we don't build, collected from the inbox (or a destination) into a
build and published from it with no draft, through the registered connectors."""

import json
from pathlib import Path
from unittest.mock import MagicMock

import pytest

from dcpy.connectors.registry import VersionedConnector
from dcpy.connectors.s3 import S3Connector
from dcpy.lifecycle import approvals, connector_registry, events, products
from dcpy.lifecycle.builds import collect, run
from dcpy.lifecycle.launch import BuildRequest
from dcpy.lifecycle.stores import connectors
from dcpy.lifecycle.stores.models import PublishKey
from dcpy.utils import s3

from ..conftest import RECIPES_BUCKET

PRODUCT = "made_elsewhere"
VERSION = "20261201"
BUCKET = "collect-stores"
BUILDS = "test.collect.builds"
PUBLISHED = "test.collect.published"
INBOX = "test.collect.inbox"
UPLOAD = f"inbox/published/{PRODUCT}/{VERSION}/"


@pytest.fixture
def products_dir(tmp_path: Path) -> Path:
    (tmp_path / PRODUCT).mkdir()
    (tmp_path / PRODUCT / "recipe.yml").write_text(
        f"name: Made elsewhere\nproduct: {PRODUCT}\ncollect: true\n"
    )
    (tmp_path / "built").mkdir()
    (tmp_path / "built" / "recipe.yml").write_text("name: Built\nproduct: built\n")
    return tmp_path


@pytest.fixture
def stores(create_buckets, monkeypatch):
    """Builds and published connectors in their own bucket, and an inbox in the recipes
    bucket's inbox/, under non-default names chosen by env var."""
    s3.client().create_bucket(Bucket=BUCKET)
    builds = connectors.create_builds_connector(conn_type=BUILDS, s3_bucket=BUCKET)
    published = connectors.create_published_connector(
        conn_type=PUBLISHED, s3_bucket=BUCKET
    )
    inbox = S3Connector(conn_type=INBOX, bucket=RECIPES_BUCKET, prefix="inbox/")
    for conn in (builds, published, inbox):
        connector_registry.connectors.register(conn, conn_type=conn.conn_type)
    monkeypatch.setenv("DCPY_BUILDS_CONNECTOR", BUILDS)
    monkeypatch.setenv("DCPY_PUBLISHED_CONNECTOR", PUBLISHED)
    monkeypatch.setenv("DCPY_INBOX_CONNECTOR", INBOX)
    return builds, published


def _upload(path: str, body: str, uploader: str | None = None) -> None:
    s3.client().put_object(
        Bucket=RECIPES_BUCKET,
        Key=f"{UPLOAD}{path}",
        Body=body.encode(),
        Metadata={"uploader": uploader} if uploader else {},
    )


def _keys(prefix: str) -> set[str]:
    listed = s3.client().list_objects_v2(Bucket=BUCKET, Prefix=prefix)
    return {o["Key"].removeprefix(prefix) for o in listed.get("Contents", [])}


def _published_metadata(published) -> dict:
    key = f"{published.version_path(PRODUCT, VERSION)}/build/build_metadata.json"
    return json.loads(s3.client().get_object(Bucket=BUCKET, Key=key)["Body"].read())


def _build_metadata(builds, build_id: str) -> dict:
    key = f"{builds.version_path(PRODUCT, build_id)}/build_metadata.json"
    return json.loads(s3.client().get_object(Bucket=BUCKET, Key=key)["Body"].read())


def test_the_recipe_marks_it(products_dir):
    assert [p.name for p in products.collected(products_dir)] == [PRODUCT]
    assert {p.name for p in products.buildable(products_dir)} == {PRODUCT, "built"}


def test_a_build_refuses_it(products_dir):
    with pytest.raises(ValueError, match="isn't built here"):
        run.plan(BuildRequest(product=PRODUCT), products_dir=products_dir)


def test_lists_uploads(stores):
    _upload("areas/areas.csv", "id\n1\n")
    _upload("areas/readme.txt", "hi\n")
    s3.client().put_object(
        Bucket=RECIPES_BUCKET, Key="inbox/published/other/1/x.csv", Body=b""
    )
    s3.client().put_object(Bucket=RECIPES_BUCKET, Key="inbox/stray.csv", Body=b"")
    [upload] = collect.uploads([PRODUCT])
    assert (upload.product, upload.version, upload.files) == (PRODUCT, VERSION, 2)
    assert upload.location == f"s3://{RECIPES_BUCKET}/{UPLOAD}"
    assert {u.product for u in collect.uploads()} == {PRODUCT, "other"}


def test_collects_the_upload_and_publishes_it(stores, products_dir, monkeypatch):
    seen: list = []
    monkeypatch.setattr(events, "_handlers", [("test", seen.append)])
    builds, published = stores
    _upload("areas/areas.csv", "id\n1\n", uploader="gis-person")
    _upload("areas/readme.txt", "hi\n")

    build_id = collect.collect(PRODUCT, VERSION, products_dir=products_dir)
    assert build_id.endswith(f"-{VERSION}")
    build = f"{builds.version_path(PRODUCT, build_id)}/"
    assert _keys(build) == {
        "areas/areas.csv",
        "areas/readme.txt",
        "build_metadata.json",
    }

    key = collect.publish(PRODUCT, build_id)
    assert key == PublishKey(PRODUCT, VERSION)
    assert _keys(f"{PRODUCT}/{VERSION}/published/build/") == _keys(build)
    md = _published_metadata(published)
    assert (md["version"], md["build_id"]) == (VERSION, build_id)
    assert md["recipe"]["collect"] is True
    approval = approvals.Approval.model_validate(md["approval"])
    assert approval.approver == "gis-person"
    assert approval.revision is None
    assert approval.link == f"s3://{RECIPES_BUCKET}/{UPLOAD}"
    assert seen == [
        events.VersionPublished(store=PUBLISHED, product=PRODUCT, version=VERSION)
    ]

    # published versions are immutable
    with pytest.raises(ValueError, match="already published"):
        collect.collect(PRODUCT, VERSION, products_dir=products_dir)
    with pytest.raises(ValueError, match="already exists"):
        collect.publish(PRODUCT, build_id)


def test_an_unknown_uploader(stores, products_dir):
    _upload("areas/areas.csv", "id\n1\n")
    build_id = collect.collect(PRODUCT, VERSION, products_dir=products_dir)
    md = _build_metadata(stores[0], build_id)
    assert md["approval"]["approver"] == "unknown"


def test_nothing_uploaded(stores, products_dir):
    with pytest.raises(FileNotFoundError, match="Nothing uploaded"):
        collect.collect(PRODUCT, VERSION, products_dir=products_dir)


def test_only_collected_products(stores, products_dir):
    with pytest.raises(ValueError, match="isn't collected"):
        collect.collect("built", VERSION, products_dir=products_dir)


def test_collects_from_a_destination(stores, products_dir, monkeypatch):
    """Each dataset's files at the destination, to `{dataset}/{filename}`."""
    from dcpy.lifecycle import product_metadata

    pulled: list[dict] = []

    def pull_versioned(key, version, destination_path, **kwargs):
        pulled.append({"key": key, "version": version, **kwargs})
        Path(destination_path).write_text(kwargs["file_id"])
        return {"path": destination_path}

    source = MagicMock(spec=VersionedConnector)
    source.conn_type = "test.collect.bytes"
    source.pull_versioned = pull_versioned
    connector_registry.connectors.register(source, conn_type=source.conn_type)

    def file(filename):
        f = MagicMock()
        f.file.filename = filename
        return f

    destination = MagicMock(id="bytes", type=source.conn_type)
    destination.files = [MagicMock(id="shp", custom={"url": "u"})]
    dataset = MagicMock(destinations=[destination])
    dataset.get_file_and_overrides = lambda _: file("areas.zip")
    org = MagicMock()
    org.product.return_value.metadata.datasets = ["areas"]
    org.product.return_value.dataset.return_value = dataset
    monkeypatch.setattr(product_metadata, "load", lambda: org)

    builds, _ = stores
    build_id = collect.collect(
        PRODUCT, VERSION, source="bytes", products_dir=products_dir
    )
    assert pulled == [
        {"key": f"{PRODUCT}.areas", "version": VERSION, "url": "u", "file_id": "shp"}
    ]
    build = f"{builds.version_path(PRODUCT, build_id)}/"
    assert _keys(build) == {"areas/areas.zip", "build_metadata.json"}
    assert _build_metadata(builds, build_id)["approval"]["approver"] == "bytes"

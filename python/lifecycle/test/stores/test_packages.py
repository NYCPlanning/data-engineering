"""Dataset packages and receipts in the published store: where they go, kept writes, listing."""

import json
from datetime import datetime, timezone
from pathlib import Path

import pytest

from dcpy.connectors.hybrid_pathed_storage import ObjectExistsError
from dcpy.lifecycle import connector_registry, products
from dcpy.lifecycle.stores import packages
from dcpy.lifecycle.stores.connectors import PublishedConnector
from dcpy.lifecycle.stores.models import LAYOUT
from dcpy.utils import s3

from ..conftest import PUBLISHING_BUCKET

PUSHED_AT = datetime(2026, 12, 16, 15, 30, 12, tzinfo=timezone.utc)


@pytest.fixture
def published(create_buckets):
    connector_registry.connectors.register(
        PublishedConnector.create(), conn_type="edm.publishing.published"
    )
    yield
    connector_registry.connectors.clear()


def _package(tmp_path: Path, files: dict[str, str], name="package") -> Path:
    root = tmp_path / name
    for rel, content in files.items():
        (root / rel).parent.mkdir(parents=True, exist_ok=True)
        (root / rel).write_text(content)
    return root


def _keys(prefix: str) -> list[str]:
    resp = s3.client().list_objects_v2(Bucket=PUBLISHING_BUCKET, Prefix=prefix)
    return sorted(o["Key"] for o in resp.get("Contents", []))


FILES = {
    "dataset_files/colp.csv": "a,b",
    "attachments/colp_readme.pdf": "readme",
    "attachments/colp_data_dictionary.xlsx": "made just now",
}


def test_paths():
    assert LAYOUT.package_path("pluto", "25v1", "pluto") == "pluto/25v1/packages/pluto"
    assert (
        LAYOUT.receipt_path("pluto", "25v1", "pluto", "socrata", PUSHED_AT)
        == "pluto/25v1/distribution/receipts/pluto.socrata/20261216T153012Z.json"
    )


def test_push_package_is_kept(published, tmp_path):
    local = _package(tmp_path, FILES)
    key, written = packages.push_package("colp", "24c", "colp", local)
    assert (key, written) == ("colp/24c/packages/colp", True)
    assert _keys("colp/24c/packages/") == sorted(f"{key}/{f}" for f in FILES)

    # The same files again: skipped.
    assert packages.push_package("colp", "24c", "colp", local) == (key, False)

    # Other files: refused, and nothing changes.
    other = _package(tmp_path, {**FILES, "dataset_files/colp.csv": "a,c"}, "other")
    with pytest.raises(ObjectExistsError, match="dataset_files/colp.csv"):
        packages.push_package("colp", "24c", "colp", other)
    extra = _package(tmp_path, {**FILES, "attachments/new.pdf": "x"}, "extra")
    with pytest.raises(ObjectExistsError, match="attachments/new.pdf"):
        packages.push_package("colp", "24c", "colp", extra)
    pulled = packages.pull_package("colp", "24c", "colp", tmp_path / "pulled")
    assert (pulled / "dataset_files/colp.csv").read_text() == "a,b"


def test_generated_files_compare_by_name(published, tmp_path):
    packages.push_package("colp", "24c", "colp", _package(tmp_path, FILES))
    regenerated = _package(
        tmp_path,
        {**FILES, "attachments/colp_data_dictionary.xlsx": "made later"},
        "again",
    )
    generated = {"attachments/colp_data_dictionary.xlsx"}
    assert packages.push_package(
        "colp", "24c", "colp", regenerated, generated=generated
    ) == ("colp/24c/packages/colp", False)


def test_pull_missing_package(published, tmp_path):
    with pytest.raises(FileNotFoundError, match="package it first"):
        packages.pull_package("colp", "24c", "colp", tmp_path / "pulled")


def _receipt(**kwargs) -> packages.Receipt:
    return packages.Receipt(
        **{
            "product": "colp",
            "version": "24c",
            "dataset": "colp",
            "destination_id": "socrata_prod",
            "destination_type": "socrata",
            "pushed_at": PUSHED_AT,
            "package": "colp/24c/packages/colp",
            "files": sorted(FILES),
            "publish": False,
            "metadata_only": False,
            "result_summary": "Distribution succeeded",
            **kwargs,
        }
    )


def test_receipts(published):
    first = packages.write_receipt(_receipt())
    assert (
        first
        == "colp/24c/distribution/receipts/colp.socrata_prod/20261216T153012Z.json"
    )
    body = s3.client().get_object(Bucket=PUBLISHING_BUCKET, Key=first)["Body"].read()
    assert packages.Receipt.model_validate(json.loads(body)) == _receipt()

    # Pushing again leaves another receipt.
    later = PUSHED_AT.replace(minute=45)
    packages.write_receipt(_receipt(pushed_at=later))
    assert len(_keys("colp/24c/distribution/receipts/colp.socrata_prod/")) == 2


def test_list_packages_and_receipts(published, tmp_path):
    local = _package(tmp_path, FILES)
    packages.push_package("colp", "24c", "colp", local)
    packages.push_package("colp", "24c", "colp_points", local)
    packages.push_package("colp", "25a", "colp", local)
    packages.write_receipt(_receipt())
    packages.write_receipt(_receipt(pushed_at=PUSHED_AT.replace(minute=45)))
    packages.write_receipt(_receipt(destination_id="bytes"))
    storage = packages.storage()
    assert sorted(LAYOUT.list_packages("colp", storage)) == [
        ("24c", "colp"),
        ("24c", "colp_points"),
        ("25a", "colp"),
    ]
    assert sorted(LAYOUT.list_receipts("colp", storage)) == [
        ("24c", "colp", "bytes"),
        ("24c", "colp", "socrata_prod"),
    ]
    assert LAYOUT.list_packages("nothing", storage) == []


def _put(*keys: str) -> None:
    for key in keys:
        s3.client().put_object(Bucket=PUBLISHING_BUCKET, Key=key, Body=b"x")


def test_package_datasets_come_from_the_recipe(tmp_path):
    """What package assets are defined from, at code load: the recipe's package section."""
    root = tmp_path / "products"
    (root / "built").mkdir(parents=True)
    (root / "built" / "recipe.yml").write_text(
        """product: built
package:
  files:
  - {dataset: built, input: t, format: parquet}
  - {dataset: [built, built_by_borough], input: u, format: csv}
"""
    )
    (root / "colp").mkdir()
    (root / "colp" / "recipe.yml").write_text("product: colp\n")
    assert products.package_datasets("built", root) == ["built", "built_by_borough"]
    assert products.package_datasets("colp", root) == []
    assert products.package_datasets("no_folder", root) == []


def test_package_key_follows_the_stored_version(published):
    _put(
        "pluto/26v1/published/build/build_metadata.json",
        "pluto/26v1/published/package/pluto/dataset_files/a.csv",
        "pluto/26v1/published/package/pluto_by_borough/dataset_files/b.csv",
        # published before its build packaged: packaged from BYTES
        "pluto/25v4/published/build/build_metadata.json",
        "pluto/25v4/packages/pluto/dataset_files/a.csv",
    )
    # the version holds the dataset's package: that's it
    assert (
        packages.package_key("pluto", "26v1", "pluto_by_borough")
        == "pluto/26v1/published/package/pluto_by_borough"
    )
    # it doesn't: the stopgap's folder, whether or not it's there yet
    assert packages.package_key("pluto", "25v4", "pluto") == "pluto/25v4/packages/pluto"
    assert packages.package_key("pluto", "26v1", "other") == "pluto/26v1/packages/other"
    assert packages.published_packages("pluto", "26v1") == {
        "pluto": "pluto/26v1/published/package/pluto",
        "pluto_by_borough": "pluto/26v1/published/package/pluto_by_borough",
    }
    assert packages.published_packages("pluto", "25v4") == {}
    # listing: both kinds, one partition each
    assert packages.list_packages("pluto", packages.storage()) == [
        ("25v4", "pluto"),
        ("26v1", "pluto"),
        ("26v1", "pluto_by_borough"),
    ]


def test_published_packages_are_pulled_and_not_pushed(published, tmp_path):
    _put(
        "pluto/26v1/published/build/build_metadata.json",
        "pluto/26v1/published/package/pluto/dataset_files/a.csv",
    )
    pulled = packages.pull_package("pluto", "26v1", "pluto", tmp_path / "pulled")
    assert (pulled / "dataset_files/a.csv").read_text() == "x"
    with pytest.raises(ValueError, match="published with pluto's package"):
        packages.push_package("pluto", "26v1", "pluto", _package(tmp_path, FILES))
    assert _keys("pluto/26v1/packages/") == []
    # another dataset of that version can still be packaged from BYTES
    key, written = packages.push_package(
        "pluto", "26v1", "pluto_bytes", _package(tmp_path, FILES, "bytes")
    )
    assert (key, written) == ("pluto/26v1/packages/pluto_bytes", True)


def test_package_datasets_refuses_a_dataset_published_with_its_package(published):
    from dcpy.lifecycle.package import dataset_packages

    _put("pluto/26v1/published/package/pluto/dataset_files/a.csv")
    result = dataset_packages.package_dataset(
        product="pluto", dataset="pluto", version="26v1", source_id="bytes"
    )
    assert not result.success
    assert result.result_summary == "Published with its package"

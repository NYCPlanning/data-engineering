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


def _recipe(products_dir: Path, product: str, text: str) -> None:
    (products_dir / product).mkdir(parents=True)
    (products_dir / product / "recipe.yml").write_text(text)


IN_BUILD = """product: built
package:
  files:
  - {dataset: built, input: t, format: parquet}
  - {dataset: [built, built_by_borough], input: u, format: csv}
"""


@pytest.fixture
def products_dir(tmp_path, monkeypatch):
    """`built` packages in its build; `colp` has a recipe without a package section."""
    root = tmp_path / "products"
    _recipe(root, "built", IN_BUILD)
    _recipe(root, "colp", "product: colp\n")
    monkeypatch.setattr(products, "PRODUCTS_DIR", root)
    return root


def test_package_datasets_come_from_the_recipe(products_dir):
    assert products.package_datasets("built") == ["built", "built_by_borough"]
    assert products.package_datasets("colp") == []
    assert products.package_datasets("no_folder") == []


def test_package_key_resolves_in_build_or_from_bytes(products_dir):
    # in the build: the published version's package/ folder
    assert packages.packages_in_build("built")
    assert (
        packages.package_key("built", "24Q3", "built_by_borough")
        == "built/24Q3/published/package/built_by_borough"
    )
    # the stopgap, from BYTES: the version's packages/ folder
    assert not packages.packages_in_build("colp")
    assert packages.package_key("colp", "24c", "colp") == "colp/24c/packages/colp"
    assert packages.package_key("no_folder", "1", "x") == "no_folder/1/packages/x"


def test_in_build_packages_are_published_not_pushed(products_dir, published, tmp_path):
    with pytest.raises(ValueError, match="published with the version"):
        packages.push_package("built", "24Q3", "built", _package(tmp_path, FILES))
    assert _keys("built/") == []


def test_published_packages_and_listing(products_dir, published, tmp_path):
    for key in [
        "built/24Q3/published/build/build_metadata.json",
        "built/24Q3/published/package/built/dataset_files/a.csv",
        "built/24Q3/published/package/built_by_borough/dataset_files/b.csv",
        # not in the recipe's package section: not one of its packages
        "built/24Q3/published/package/stray/dataset_files/c.csv",
        "built/24Q4/published/build/build_metadata.json",
        # where packages made from BYTES go: not built's
        "built/24Q4/packages/built/dataset_files/a.csv",
    ]:
        s3.client().put_object(Bucket=PUBLISHING_BUCKET, Key=key, Body=b"x")
    assert packages.published_packages("built", "24Q3") == {
        "built": "built/24Q3/published/package/built",
        "built_by_borough": "built/24Q3/published/package/built_by_borough",
    }
    assert packages.published_packages("built", "24Q4") == {}
    assert packages.published_packages("colp", "24c") == {}
    assert sorted(packages.list_packages("built", packages.storage())) == [
        ("24Q3", "built"),
        ("24Q3", "built_by_borough"),
        ("24Q3", "stray"),
    ]
    # and distribute pulls the published one
    pulled = packages.pull_package("built", "24Q3", "built", tmp_path / "pulled")
    assert (pulled / "dataset_files/a.csv").read_text() == "x"


def test_package_datasets_refuses_a_product_that_packages_in_build(products_dir):
    from dcpy.lifecycle.launch import PackageRequest
    from dcpy.lifecycle.package import dataset_packages

    with pytest.raises(ValueError, match="packages in its build"):
        dataset_packages.run_request(PackageRequest(product="built", source="bytes"))

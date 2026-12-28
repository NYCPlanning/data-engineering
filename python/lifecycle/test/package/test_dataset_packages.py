"""Packaging a version's datasets into the published store, and distributing from there."""

import json
from datetime import datetime, timezone
from pathlib import Path

import package_and_distribute  # type: ignore[import-not-found]
import pytest

from dcpy.lifecycle import connector_registry, distribute, product_metadata
from dcpy.lifecycle.distribute import requests as distribute_requests
from dcpy.lifecycle.launch import DistributeRequest, PackageRequest
from dcpy.lifecycle.models import DistributeResult, PackageAssembleResult
from dcpy.lifecycle.package import assemble, dataset_packages
from dcpy.lifecycle.stores import packages
from dcpy.lifecycle.stores.connectors import PublishedConnector
from dcpy.utils import s3

from ..conftest import PUBLISHING_BUCKET

ORG_MD = package_and_distribute.org_md
FILES = {"dataset_files/colp.csv": "a,b", "attachments/colp_readme.pdf": "readme"}


@pytest.fixture
def published(create_buckets, monkeypatch):
    monkeypatch.setattr(product_metadata, "load", lambda **_: ORG_MD)
    connector_registry.connectors.register(
        PublishedConnector.create(), conn_type="edm.publishing.published"
    )
    yield
    connector_registry.connectors.clear()


@pytest.fixture
def assembled(monkeypatch):
    """Assembling writes FILES where it's told, as pulling from a source would."""
    calls = []

    def fake(*, product, dataset, version, source_id, path_override, **_):
        calls.append((product, dataset, version, source_id))
        root = path_override / product / dataset / version
        for rel, content in FILES.items():
            (root / rel).parent.mkdir(parents=True, exist_ok=True)
            (root / rel).write_text(content)
        return PackageAssembleResult(
            product=product,
            dataset=dataset,
            version=version,
            source_id=source_id,
            success=True,
            package_path=root,
        )

    monkeypatch.setattr(assemble, "assemble_dataset_package", fake)
    return calls


def _keys(prefix: str) -> list[str]:
    resp = s3.client().list_objects_v2(Bucket=PUBLISHING_BUCKET, Prefix=prefix)
    return sorted(o["Key"] for o in resp.get("Contents", []))


def test_request_datasets_have_the_source():
    assert dataset_packages.request_datasets(
        PackageRequest(product="colp", source="bytes"), ORG_MD
    ) == ["colp"]
    assert (
        dataset_packages.request_datasets(
            PackageRequest(product="colp", source="nowhere"), ORG_MD
        )
        == []
    )
    named = PackageRequest(product="colp", source="bytes", datasets=["x"])
    assert dataset_packages.request_datasets(named, ORG_MD) == ["x"]


def test_package_request_writes_the_package_once(published, assembled):
    request = PackageRequest(product="colp", source="bytes", version="24c")
    (result,) = dataset_packages.run_request(request)
    assert result.success, result.result_details
    assert result.key == "colp/24c/packages/colp"
    assert result.result_summary == "Packaged"
    assert result.written
    assert result.package_path is None  # the local copy is gone
    assert assembled == [("colp", "colp", "24c", "bytes")]
    assert _keys("colp/24c/packages/") == sorted(f"{result.key}/{f}" for f in FILES)

    (again,) = dataset_packages.run_request(request)
    assert again.success
    assert again.result_summary == "Already packaged, same files"
    assert not again.written


def test_package_request_fails_on_other_files(published, assembled, monkeypatch):
    request = PackageRequest(product="colp", source="bytes", version="24c")
    dataset_packages.run_request(request)
    monkeypatch.setitem(FILES, "dataset_files/colp.csv", "changed")
    (result,) = dataset_packages.run_request(request)
    assert not result.success
    assert result.result_summary == "Failed to write the package"
    assert "patch version" in (result.result_details or "")


def test_failed_assembly_writes_nothing(published, monkeypatch):
    monkeypatch.setattr(
        assemble,
        "assemble_dataset_package",
        lambda **kw: PackageAssembleResult(
            product="colp",
            dataset="colp",
            version="24c",
            source_id="bytes",
            success=False,
            result_summary="Failed to pull destination files",
            result_details="404",
        ),
    )
    (result,) = dataset_packages.run_request(
        PackageRequest(product="colp", source="bytes", version="24c")
    )
    assert not result.success
    assert result.result_details == "404"
    assert _keys("colp/") == []


@pytest.fixture
def pushes(monkeypatch):
    """Pushing to a destination succeeds, and records what it was given."""
    pushed = []

    def fake(*, product, dataset, version, destination_id, package_path, **_):
        pushed.append(
            (destination_id, sorted(packages.files(package_path)), package_path)
        )
        return DistributeResult(
            product=product,
            dataset=dataset,
            version=version,
            destination_id=destination_id,
            success=True,
            result_summary="Distribution succeeded",
            result_details="revision 7",
        )

    monkeypatch.setattr(distribute, "to_dataset_destination", fake)
    return pushed


def test_distribute_pushes_the_package_and_writes_receipts(
    published, assembled, pushes, monkeypatch
):
    times = iter(datetime(2026, 12, 16, 15, m, tzinfo=timezone.utc) for m in range(60))
    monkeypatch.setattr(packages, "now", lambda: next(times))
    dataset_packages.run_request(
        PackageRequest(product="colp", source="bytes", version="24c")
    )
    request = DistributeRequest(
        product="colp",
        version="24c",
        destination_ids=["socrata_prod", "garlic_sftp"],
    )
    results = distribute_requests.run_request(request)
    assert all(r.success for r in results), results
    assert sorted(p[0] for p in pushes) == ["garlic_sftp", "socrata_prod"]
    assert all(p[1] == sorted(FILES) for p in pushes)
    # pulled once for both destinations
    assert len({p[2] for p in pushes}) == 1

    receipts = _keys("colp/24c/distribution/receipts/")
    assert len(receipts) == 2
    assert {r.receipt for r in results} == set(receipts)
    body = s3.client().get_object(Bucket=PUBLISHING_BUCKET, Key=receipts[0])["Body"]
    receipt = json.loads(body.read())
    assert receipt["package"] == "colp/24c/packages/colp"
    assert receipt["files"] == sorted(FILES)
    assert receipt["result_details"] == "revision 7"
    assert receipt["destination_type"] in {"sftp", "socrata"}

    # Pushing again leaves another receipt.
    distribute_requests.run_request(
        request.model_copy(update={"destination_ids": ["socrata_prod"]})
    )
    assert len(_keys("colp/24c/distribution/receipts/colp.socrata_prod/")) == 2
    assert len(_keys("colp/24c/distribution/receipts/")) == 3


def test_distribute_without_a_package_fails(published, pushes):
    (result,) = distribute_requests.run_request(
        DistributeRequest(product="colp", version="24c", destination_ids=["bytes"])
    )
    assert not result.success
    assert result.result_summary == "Failed to read the package"
    assert "package it first" in (result.result_details or "")
    assert pushes == []
    assert _keys("colp/24c/distribution/receipts/") == []


def test_distribute_dry_run_pushes_nothing(published, pushes):
    results = distribute_requests.run_request(
        DistributeRequest(product="colp", version="24c", dry_run=True)
    )
    assert {r.destination_id for r in results} == {
        "bytes",
        "garlic_sftp",
        "socrata_prod",
        "socrata_unparsed",
    }
    assert all(r.success and r.result_summary == "Dry Run" for r in results)
    assert pushes == []


def test_failed_push_writes_no_receipt(published, assembled, monkeypatch):
    dataset_packages.run_request(
        PackageRequest(product="colp", source="bytes", version="24c")
    )
    monkeypatch.setattr(
        distribute,
        "to_dataset_destination",
        lambda **kw: DistributeResult(
            product="colp",
            dataset="colp",
            version="24c",
            destination_id=kw["destination_id"],
            success=False,
            result_summary="Distribution Failed",
        ),
    )
    (result,) = distribute_requests.run_request(
        DistributeRequest(product="colp", version="24c", destination_ids=["bytes"])
    )
    assert not result.success
    assert result.receipt is None
    assert _keys("colp/24c/distribution/receipts/") == []


def test_unwritten_receipt_fails_the_push(published, assembled, pushes, monkeypatch):
    dataset_packages.run_request(
        PackageRequest(product="colp", source="bytes", version="24c")
    )

    def no_receipt(_):
        raise ConnectionError("store is down")

    monkeypatch.setattr(packages, "write_receipt", no_receipt)
    (result,) = distribute_requests.run_request(
        DistributeRequest(product="colp", version="24c", destination_ids=["bytes"])
    )
    assert not result.success
    assert result.result_summary == "Pushed, but writing its receipt failed"
    assert "revision 7" in (result.result_details or "")


def test_package_path_is_local(tmp_path: Path):
    """A distributed package's files, relative to it."""
    (tmp_path / "a").mkdir()
    (tmp_path / "a" / "b.csv").write_text("x")
    assert packages.files(tmp_path) == ["a/b.csv"]


def test_requests_without_a_version_take_the_newest_published(
    published, assembled, pushes, monkeypatch
):
    from dcpy.lifecycle import destination_versions

    monkeypatch.setattr(destination_versions, "newest_published", lambda p: "24c")
    (result,) = dataset_packages.run_request(
        PackageRequest(product="colp", source="bytes")
    )
    assert result.success, result.result_details
    assert assembled == [("colp", "colp", "24c", "bytes")]

    results = distribute_requests.run_request(
        DistributeRequest(product="colp", destination_ids=["socrata_prod"])
    )
    assert [r.version for r in results] == ["24c"]


def test_requests_without_a_version_need_one_published(published, monkeypatch):
    from dcpy.lifecycle import destination_versions

    monkeypatch.setattr(destination_versions, "newest_published", lambda p: None)
    with pytest.raises(AssertionError, match="no published version"):
        dataset_packages.run_request(PackageRequest(product="colp", source="bytes"))
    with pytest.raises(AssertionError, match="no published version"):
        distribute_requests.run_request(DistributeRequest(product="colp"))

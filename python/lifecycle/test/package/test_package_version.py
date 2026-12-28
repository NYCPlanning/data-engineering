"""Packaging a version renders product metadata at that version, whatever version product
metadata was last edited for: the BYTES files pulled, packaged_metadata.yml and the OTI data
dictionary all carry the request's version."""

from collections.abc import Iterator
from pathlib import Path

import openpyxl
import pytest
import yaml

from dcpy.lifecycle import connector_registry, data_loader, package_layout
from dcpy.lifecycle.launch import PackageRequest
from dcpy.lifecycle.package import dataset_packages
from dcpy.lifecycle.stores.connectors import PublishedConnector
from dcpy.utils import s3

from ..conftest import PUBLISHING_BUCKET

PRODUCT = "cscl"
DATASET = "fire_companies"
VERSION = "31x"
BYTES_URL = "https://s-media.nyc.gov/agencies/dcp/assets/files/zip/data-tools/bytes/fire-companies/nyfc_31x.zip"


@pytest.fixture
def bytes_pulls(create_buckets, monkeypatch) -> Iterator[list[str]]:
    """BYTES, serving a placeholder at any url; records the urls pulled."""
    connector_registry.connectors.register(
        PublishedConnector.create(), conn_type="edm.publishing.published"
    )
    urls: list[str] = []

    def pull_dataset(ds, stage, *, dest_dir_override: Path):
        urls.append(ds.custom["url"])
        dest_dir_override.write_bytes(b"served")
        return dest_dir_override

    monkeypatch.setattr(data_loader, "pull_dataset", pull_dataset)
    yield urls
    connector_registry.connectors.clear()


def _object(key: str) -> bytes:
    return s3.client().get_object(Bucket=PUBLISHING_BUCKET, Key=key)["Body"].read()


def test_package_renders_the_requested_version(bytes_pulls, tmp_path: Path):
    (result,) = dataset_packages.run_request(
        PackageRequest(
            product=PRODUCT,
            source="bytes",
            version=VERSION,
            datasets=[DATASET],
            validate_dataset_files=False,
        )
    )
    assert result.success, result.result_details
    assert BYTES_URL in bytes_pulls

    prefix = f"{result.key}/"
    packaged = yaml.safe_load(_object(prefix + package_layout.PACKAGED_METADATA))
    assert f"Current version: {VERSION}" in packaged["attributes"]["description"]

    xlsx = tmp_path / "data_dictionary.xlsx"
    xlsx.write_bytes(_object(prefix + "attachments/data_dictionary.xlsx"))
    cells = [
        str(c.value)
        for ws in openpyxl.load_workbook(xlsx).worksheets
        for row in ws.iter_rows()
        for c in row
        if c.value is not None
    ]
    assert any(f"Current version: {VERSION}" in c for c in cells)

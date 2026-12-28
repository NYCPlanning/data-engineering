"""Packaging from BYTES: files BYTES serves inside a zip are taken out of it, by their
destination file entries (dcpy.lifecycle.destination_files)."""

import shutil
import zipfile
from pathlib import Path
from unittest.mock import MagicMock

import pytest

import dcpy.product_metadata.models.metadata.product as md
from dcpy.lifecycle import data_loader, destination_files
from dcpy.lifecycle.package import assemble

DESTINATION = "bytes_dest_with_individual_files"
# BYTES's file_id -> the file it serves, in the fixture
SERVED = {
    "my_zip": "readme_and_data_file.zip",
    "points_and_lines": "points_and_lines_shp.zip",
}


@pytest.fixture
def package_path():
    import package_and_distribute  # type: ignore[import-not-found]

    return package_and_distribute.PACKAGE_PATH_ASSEMBLED


@pytest.fixture
def metadata(package_path: Path):
    return md.Metadata.from_path(package_path / "metadata.yml")


@pytest.fixture
def pulls(metadata, package_path, monkeypatch) -> list[str]:
    """BYTES, serving the fixture's zips; records each file_id pulled."""
    pulled: list[str] = []

    def pull_dataset(ds, stage, *, dest_dir_override):
        file_id = ds.custom["file_id"]
        pulled.append(file_id)
        out = dest_dir_override / SERVED[file_id]
        shutil.copy(package_path / "served" / SERVED[file_id], out)
        return out

    org = MagicMock()
    org.product.return_value.dataset.return_value = metadata
    monkeypatch.setattr(assemble.org_metadata_loader, "load", lambda **_: org)
    monkeypatch.setattr(data_loader, "pull_dataset", pull_dataset)
    return pulled


def _files(path: Path) -> list[str]:
    return sorted(
        p.relative_to(path).as_posix() for p in path.rglob("*") if p.is_file()
    )


def test_files_from_zips(pulls, tmp_path: Path):
    assemble.pull_destination_files(
        "test", "test", DESTINATION, "24a", destination_path=tmp_path
    )

    assert _files(tmp_path) == [
        "attachments/readme.pdf",
        "dataset_files/data_file.xlsx",
        "dataset_files/lines.zip",
        "dataset_files/points.zip",
        "packaged_metadata.yml",
    ], "each file at its product-metadata path; what BYTES served isn't packaged"
    assert pulls == ["my_zip", "points_and_lines"], "each served zip is pulled once"

    for layer in ["points", "lines"]:
        shapefile = tmp_path / "dataset_files" / f"{layer}.zip"
        assert set(zipfile.ZipFile(shapefile).namelist()) == {
            f"{layer}.{ext}" for ext in destination_files.SHAPEFILE_SUFFIXES
        }


def test_metadata_only(pulls, tmp_path: Path):
    assemble.pull_destination_files(
        "test",
        "test",
        DESTINATION,
        "24a",
        destination_path=tmp_path,
        metadata_only=True,
    )
    assert _files(tmp_path) == ["attachments/readme.pdf", "packaged_metadata.yml"]
    assert pulls == ["my_zip"]


def test_connector_args_leave_out_where_the_file_is():
    f = md.DestinationFile(
        id="primary_csv",
        custom={"file_id": "csv_zip", "url": "u", "unzip": "a.csv", "key": "k"},
    )
    assert destination_files.connector_args(f) == {"file_id": "csv_zip", "url": "u"}
    assert destination_files.is_contained(f)

    plain = md.DestinationFile(id="readme", custom={"url": "u"})
    assert destination_files.connector_args(plain) == {"file_id": "readme", "url": "u"}
    assert not destination_files.is_contained(plain)


def test_missing_member(package_path: Path, tmp_path: Path):
    with pytest.raises(FileNotFoundError, match="nope.csv"):
        destination_files.unzip_member(
            package_path / "served" / "readme_and_data_file.zip",
            "nope.csv",
            tmp_path / "out.csv",
        )
    with pytest.raises(FileNotFoundError, match="nope"):
        destination_files.zip_shapefile_layer(
            package_path / "served" / "points_and_lines_shp.zip",
            "nope",
            tmp_path / "out.zip",
        )

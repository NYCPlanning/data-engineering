from pathlib import Path
from unittest import mock
from unittest.mock import MagicMock, call

import pytest

import dcpy.product_metadata.models.metadata.product as md
from dcpy.connectors.socrata import publish
from dcpy.gde.connectors.open_data_nyc import OpenDataConnector

# The assembled package fixture lifecycle's packaging tests use.
PACKAGE_PATH_ASSEMBLED = (
    Path(__file__).parents[3]
    / "lifecycle"
    / "test"
    / "resources"
    / "package_and_distribute"
    / "packages"
    / "assembled_package_and_metadata"
)

open_data_conn = OpenDataConnector()
open_data_conn.SOCRATA_DOMAIN = "mock.data.cityofnewyork.us"
open_data_conn.PRE_PUBLISH_SLEEP_SECS = 0


@pytest.fixture
def package_path():
    return PACKAGE_PATH_ASSEMBLED


@pytest.fixture
def metadata(package_path: Path):
    return md.Metadata.from_path(package_path / "metadata.yml")


def test_push_dataset_raises_exceptions_no_four_four(
    metadata: md.Metadata, package_path: Path
):
    non_socrata_dest = [
        d
        for d in metadata.destinations
        if d.type == "socrata" and not d.custom.get("four_four")
    ][0]
    # No four-four for socrata
    with pytest.raises(Exception, match=publish.ERROR_MISSING_FOUR_FOUR):
        open_data_conn.distribute_dataset(
            metadata=metadata,
            dataset_destination_id=non_socrata_dest.id,
            dataset_package_path=Path("./"),
        )


def test_socrata_destination_file_uses_multiple_dataset_files(metadata: md.Metadata):
    destination = "socrata"
    for f in metadata.get_destination(destination).files:
        f.custom["destination_use"] = publish.DestinationUses.dataset_file

    with pytest.raises(Exception, match=publish.ERROR_WRONG_DATASET_FILE_COUNT):
        open_data_conn.distribute_dataset(
            metadata=metadata,
            dataset_destination_id=destination,
            dataset_package_path=Path("./"),
        )


@mock.patch("dcpy.connectors.socrata.publish.Dataset")
def test_flow_happy_path(mock_dataset, metadata: md.Metadata):
    mock_dataset_instance = mock_dataset.return_value

    mock_revision = MagicMock(name="mock_revision")
    mock_dataset_instance.create_replace_revision.return_value = mock_revision

    destination = "socrata"
    dataset_file_id = "data_file"

    open_data_conn.distribute_dataset(
        metadata=metadata,
        dataset_destination_id=destination,
        dataset_package_path=Path("./"),
        publish=True,
    )

    mock_dataset_instance.create_replace_revision.assert_called_once()

    assert mock_revision.upload_attachment.call_count == 2, (
        "The correct number of attachments should have uploaded"
    )

    expected_attachment_upload_calls = [
        call(dest_file_name="readme.pdf", path=Path("attachments/readme.pdf")),
        call(dest_file_name="my_overriden_name.zip", path=Path("attachments/my.zip")),
    ]
    mock_revision.upload_attachment.assert_has_calls(
        expected_attachment_upload_calls, any_order=True
    )

    mock_revision.patch_metadata.assert_called_once()
    patch_metadata_args = mock_revision.patch_metadata.call_args.kwargs["metadata"]
    overridden_dataset_name = [
        f
        for f in metadata.get_destination(destination).files
        if f.id == dataset_file_id
    ][0].dataset_overrides.attributes.display_name
    assert patch_metadata_args.name == overridden_dataset_name, (
        "The Metadata's name should be correct in the patch md call"
    )
    assert (
        patch_metadata_args.metadata["rowLabel"] == metadata.attributes.each_row_is_a
    ), "`Each Row Is A: `should be set correctly."

    mock_revision.push_blob.assert_called_once()

    mock_revision.apply.assert_called_once()
    mock_dataset_instance.discard_open_revisions.assert_called_once()


@mock.patch("dcpy.connectors.socrata.publish.Dataset")
def test_flow_shapefile(mock_dataset, metadata: md.Metadata):
    mock_dataset_instance = mock_dataset.return_value

    mock_revision = MagicMock(name="mock_revision")
    mock_dataset_instance.create_replace_revision.return_value = mock_revision

    destination = "socrata"
    dataset_file_id = "data_file"

    metadata.get_file_and_overrides(dataset_file_id).file.type = "shapefile"
    metadata.get_destination(destination).custom["is_unparsed_dataset"] = False
    for f in metadata.get_destination(destination).files:
        f.custom["destination_use"] = (
            publish.DestinationUses.dataset_file
            if f.id == dataset_file_id
            else publish.DestinationUses.attachment
        )

    open_data_conn.distribute_dataset(
        metadata=metadata,
        dataset_destination_id=destination,
        dataset_package_path=Path("./"),
        publish=True,
    )
    mock_revision.push_shp.assert_called_once()


@mock.patch("dcpy.connectors.socrata.publish.Dataset")
def test_flow_csv(mock_dataset, metadata: md.Metadata):
    mock_dataset_instance = mock_dataset.return_value

    mock_revision = MagicMock(name="mock_revision")
    mock_dataset_instance.create_replace_revision.return_value = mock_revision

    destination = "socrata"
    dataset_file_id = "data_file"

    metadata.get_file_and_overrides(dataset_file_id).file.type = "csv"
    metadata.get_destination(destination).custom["is_unparsed_dataset"] = False
    for f in metadata.get_destination(destination).files:
        f.custom["destination_use"] = (
            publish.DestinationUses.dataset_file
            if f.id == dataset_file_id
            else publish.DestinationUses.attachment
        )

    open_data_conn.distribute_dataset(
        metadata=metadata,
        dataset_destination_id=destination,
        dataset_package_path=Path("./"),
        publish=True,
    )

    mock_revision.push_csv.assert_called_once()


@mock.patch("dcpy.connectors.socrata.publish.Dataset")
def test_overriden_dataset_file_name(mock_dataset, metadata: md.Metadata):
    """
    We'll often have files named differently in our package vs in our destination.
    (for example, a version is appended. package: my_shp.zip -> socrata: my_shp_24b.zip

    This tests the case when we have a blob dataset (an xlsx) that needs to be pushed
    with a different filename.
    """
    mock_dataset_instance = mock_dataset.return_value

    mock_revision = MagicMock(name="mock_revision")
    mock_dataset_instance.create_replace_revision.return_value = mock_revision

    destination = "socrata"
    dataset_file_id = "data_file"
    overridden_dataset_file_name = "my_overridden_shp.xlsx"

    # Set a filename override at the socrata destination
    file_overrides = [
        f
        for f in metadata.get_destination(destination).files
        if f.id == dataset_file_id
    ][0].file_overrides
    file_overrides.filename = overridden_dataset_file_name

    open_data_conn.distribute_dataset(
        metadata=metadata,
        dataset_destination_id=destination,
        dataset_package_path=Path("./"),
        publish=True,
    )

    package_dataset_file_path = (
        Path("dataset_files")
        / metadata.get_file_and_overrides(dataset_file_id).file.filename
    )
    mock_revision.push_blob.assert_called_once_with(
        package_dataset_file_path, dest_filename=overridden_dataset_file_name
    )


@mock.patch("dcpy.connectors.socrata.publish.Dataset")
def test_metadata_only_deployments(mock_dataset, metadata: md.Metadata):
    mock_dataset_instance = mock_dataset.return_value

    mock_revision = MagicMock(name="mock_revision")
    mock_dataset_instance.create_replace_revision.return_value = mock_revision

    destination = "socrata"

    open_data_conn.distribute_dataset(
        metadata=metadata,
        dataset_destination_id=destination,
        dataset_package_path=Path("./"),
        publish=True,
        metadata_only=True,
    )

    mock_dataset_instance.create_replace_revision.assert_called_once()

    assert not mock_revision.push_csv.called
    assert not mock_revision.push_xlsx.called
    assert not mock_revision.push_blob.called
    assert not mock_revision.push_shp.called

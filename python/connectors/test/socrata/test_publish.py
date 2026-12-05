import itertools
from pathlib import Path
from unittest.mock import MagicMock

import pytest
from socrata.output_schema import OutputSchema

import dcpy.product_metadata.models.metadata.product as md
from dcpy.connectors.socrata import publish


@pytest.fixture
def package_path():
    import package_and_distribute  # type: ignore[import-not-found]

    return package_and_distribute.PACKAGE_PATH_ASSEMBLED


@pytest.fixture
def metadata(package_path: Path):
    return md.Metadata.from_path(package_path / "metadata.yml")


def test_socrata_destination_file_uses(metadata: md.Metadata):
    socrata_dest = publish.SocrataDestination(metadata, destination_id="socrata")
    assert socrata_dest.attachment_ids == {"readme", "my_zip"}
    assert socrata_dest.dataset_file_id == "data_file"
    assert socrata_dest.is_unparsed_dataset


def test_column_reconcilation_missing_columns_error():
    """Test that our metadata columns reconcile with Socrata columns.
    Specifically, the case where the md pushed to socrata contains an
    unaccounted for columns, and vice versa.
    """

    def _column(field_name) -> dict:
        return {"field_name": field_name, "transform": {"failure_details": None}}

    in_theirs_and_ours = _column("abc_api")
    in_theirs_missing_from_ours = _column("missing_from_ours")
    rds = publish.RevisionDataSource(
        output_schema=OutputSchema(
            None,
            {
                "resource": {
                    "output_columns": [in_theirs_and_ours, in_theirs_missing_from_ours],
                    "sort_bys": {},
                },
                "links": {},
            },
        ),
    )

    in_ours_missing_theirs = md.DatasetColumn(
        id="ours_id", name="ours_name", custom={"api_name": "in_ours_missing_theirs"}
    )
    try:
        rds.calculate_pushed_col_metadata(
            our_columns=[
                in_ours_missing_theirs,
                md.DatasetColumn(  # should be matched
                    id="abc_id",
                    name="abc_name",
                    custom={"api_name": in_theirs_and_ours["field_name"]},
                ),
            ]
        )
    except Exception as e:
        err = e
    assert err, "An Exception should have been thrown"
    err_data = err.args[0]

    assert rds.MISSING_COLUMN_ERROR == err_data["type"], (
        "The Error type should be correct."
    )

    assert [in_ours_missing_theirs.custom.get("api_name")] == err_data[
        "missing_from_theirs"
    ], "Their missing columns should be calculated correctly"

    assert [in_theirs_missing_from_ours["field_name"]] == err_data[
        "missing_from_ours"
    ], "Our missing columns should be calculated correctly"


def test_column_reconcilation_happy_path():
    """Test that our metadata columns reconcile with Socrata columns."""

    our_columns = [
        md.DatasetColumn(
            id="a_id",
        ),
        md.DatasetColumn(
            id="b_id",
            name="b_name",
        ),
        md.DatasetColumn(
            id="c_id",
            name="c_name",
            custom={"api_name": "c_api"},
        ),
    ]

    their_column_names_ordered = [
        our_columns[0].id,
        our_columns[1].id,
        our_columns[2].custom["api_name"],
    ]

    # cycle through every possible disordering of their columns
    for their_column_names_disordered in itertools.permutations(
        their_column_names_ordered
    ):
        cols = [
            {
                "id": f"{n}_soc_id",
                "field_name": n,
                "transform": {"failure_details": None},
                "position": i,
            }
            for i, n in enumerate(their_column_names_disordered)
        ]
        mock = MagicMock()
        mock.transform = lambda a: a
        rds = publish.RevisionDataSource(
            output_schema=OutputSchema(
                None,
                {"resource": {"output_columns": cols, "sort_bys": {}}, "links": {}},
                parent=mock,
            ),
        )

        output_schema = rds.push_socrata_column_metadata(our_columns)
        print(output_schema)
        assert their_column_names_ordered == [
            c["field_name"]
            for c in sorted(
                output_schema["output_columns"],
                key=lambda c: c["position"],
            )
        ], "The socrata columns should have correct positions"

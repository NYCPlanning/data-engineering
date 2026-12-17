import pytest

from dcpy.product_metadata.models.metadata import org as md
from dcpy.product_metadata.models.metadata.product import Destination


@pytest.mark.parametrize(
    ("filters", "expected_destination_paths", "description"),
    [
        (
            {
                "product_ids": {"test_dcpy"},
                "dataset_ids": {"test_overrides"},
                "destination_filter": {"types": {"open_data", "bytes"}},
            },
            [
                "test_dcpy.test_overrides.bytes",
                "test_dcpy.test_overrides.socrata",
            ],
            "Filtering for test_dcpy product with multiple types",
        ),
        (
            {"destination_filter": {"tags": {"test_tag"}}},
            ["test_dcpy.test_overrides.socrata"],
            "Filtering with just tags",
        ),
        (
            {"dataset_ids": {"test_overrides"}},
            [
                "test_dcpy.test_overrides.bytes",
                "test_dcpy.test_overrides.socrata",
            ],
            "Filtering with dataset_ids",
        ),
    ],
)
def test_query_destinations(
    org_md: md.OrgMetadata, filters, expected_destination_paths, description
):
    """Test querying destinations with various filters."""
    result = org_md.query_product_dataset_destinations(**filters)
    assert sorted(result) == sorted(expected_destination_paths), (
        f"Failure: {description}"
    )


def test_query_destinations_no_filters(test_dcpy_product):
    """Test that querying with no filters returns all destinations."""
    all_dataset_destination_paths = sorted(
        [dest["destination_path"] for dest in test_dcpy_product.all_destinations()]
    )

    assert (
        all_dataset_destination_paths == test_dcpy_product.query_dataset_destinations()
    ), "If no truthy filters are passed, all destinations should be returned"


def test_destination_auto_defaults(test_dcpy_product):
    """bytes destinations default to auto: false at the org level; others to true."""
    dests = {d.id: d for d in test_dcpy_product.dataset("test_overrides").destinations}
    assert dests["bytes"].auto is False
    assert dests["socrata"].auto is True


def test_destination_auto_explicit_override_wins(test_dcpy_product):
    ds = test_dcpy_product.dataset("test_overrides").model_copy(deep=True)
    for d in ds.destinations:
        d.auto = {"bytes": True, "socrata": False}[d.id]
    ds.apply_destination_type_defaults(
        {"bytes": md.DestinationTypeDefaults(auto=False)}
    )
    assert ds.query_destinations(auto=True) == ["bytes"]
    assert ds.query_destinations(auto=False) == ["socrata"]


def test_destination_auto_unset_without_type_default():
    assert Destination(id="x", type="anything").is_auto


def test_query_auto_destinations(org_md: md.OrgMetadata):
    assert org_md.query_auto_destinations(
        product_ids={"test_dcpy"}, dataset_ids={"test_overrides"}
    ) == ["test_dcpy.test_overrides.socrata"]

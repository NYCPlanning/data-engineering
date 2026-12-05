import pytest
from pydantic import ValidationError

import dcpy.product_metadata.models.metadata.product as md


def _metadata(custom: dict) -> md.Metadata:
    return md.Metadata.model_validate(
        {
            "id": "ds",
            "attributes": {"display_name": "DS", "each_row_is_a": "Row"},
            "destinations": [{"id": "blob", "type": "storage", "custom": custom}],
        }
    )


def test_defaults_and_render():
    dest = md.StorageDestination.from_destination(
        _metadata({"connector": "my.store"}).get_destination("blob")
    )
    assert dest.connector == "my.store"
    assert dest.render_path(product="p", dataset="d", version="1") == "p/1/d"


def test_render_strips_trailing_slash():
    dest = md.StorageDestination(connector="c", path="/out/{destination_id}/")
    assert dest.render_path(destination_id="x") == "/out/x"


@pytest.mark.parametrize(
    "custom, error",
    [
        ({}, "connector"),
        ({"connector": "c", "path": "{product}/{bucket}"}, "['bucket']"),
        ({"connector": "c", "path": "{product"}, "can't parse"),
        ({"connector": "c", "path": "/"}, "can't be empty"),
        ({"connector": "c", "pth": "x"}, "pth"),
    ],
)
def test_invalid_config_is_a_validation_error(custom, error):
    errors = _metadata(custom).validate_consistency()
    assert len(errors) == 1
    assert errors[0].startswith("INVALID STORAGE DESTINATION: destination blob")
    assert error in errors[0]


def test_valid_config_has_no_errors():
    assert not _metadata(
        {"connector": "c", "path": "x/{version}"}
    ).validate_consistency()


def test_other_types_are_rejected():
    dest = md.Destination(id="s", type="socrata")
    with pytest.raises(ValueError, match="not 'storage'"):
        md.StorageDestination.from_destination(dest)
    with pytest.raises(ValidationError):
        md.StorageDestination.model_validate({"path": "x"})

import pytest
from pydantic import ValidationError

from dcpy.lifecycle.ingest.models import (
    ArchivedDataSource,
    DatasetDefinition,
    IngestedDataset,
)

from .shared import RESOURCES, get_yaml


@pytest.mark.parametrize("acl", ["private", "public-read"])
def test_archived_config_with_acl_loads(acl):
    """config.json archived in edm-recipes before ACLs were dropped carries `acl`,
    at the top level and in its source. It loads, and the field is dropped."""
    config = get_yaml(RESOURCES / "configs" / "test_dataset.json")
    config["acl"] = acl
    config["source"]["acl"] = acl

    dataset = IngestedDataset(**config)

    dumped = dataset.model_dump()
    assert "acl" not in dumped
    assert "acl" not in dumped["source"]


def test_archived_raw_config_with_acl_loads():
    config = get_yaml(RESOURCES / "configs" / "datasource.json")
    config["acl"] = "public-read"
    for dataset in config["datasets"]:
        dataset["acl"] = "private"

    archived = ArchivedDataSource(**config)

    assert "acl" not in archived.model_dump()
    assert "acl" not in archived.details.model_dump()


def test_template_with_acl_rejected():
    """Templates are ours, and none set `acl` any more."""
    definition = {
        "id": "x",
        "acl": "private",
        "attributes": {"name": "x"},
        "ingestion": {
            "source": {"type": "local_file", "key": "x.csv"},
            "file_format": {"type": "csv"},
        },
    }
    with pytest.raises(ValidationError, match="acl"):
        DatasetDefinition(**definition)

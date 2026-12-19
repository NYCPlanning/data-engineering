import json
from unittest.mock import patch

import pytest

from dcpy.connectors.hybrid_pathed_storage import PathedStorageConnector, StorageType
from dcpy.lifecycle.builds import utils
from dcpy.lifecycle.stores import connectors
from dcpy.lifecycle.stores.models import LAYOUT, PublishKey

RELEASE = PublishKey("pluto", "25v1")


@pytest.fixture
def published_conn(tmp_path):
    """A published store on local disk holding one pluto release."""
    files = tmp_path / LAYOUT.files_path(RELEASE)
    files.mkdir(parents=True)
    (files / "source_data_versions.csv").write_text(
        "schema_name,v\ndof_pts,20250101\ndcp_zoningdistricts,20241201\n"
    )
    (files / "build_metadata.json").write_text(json.dumps({"recipe": {"version": 1}}))
    conn = connectors.create_published_connector(
        PathedStorageConnector.from_storage_kwargs(
            conn_type="local_published",
            storage_backend=StorageType.LOCAL,
            local_dir=tmp_path,
        )
    )
    with patch.object(utils, "get_published_default_connector", return_value=conn):
        yield conn


def test_get_source_data_versions(published_conn):
    result = utils.get_source_data_versions(RELEASE)

    assert result.index.name == "datalibrary_name"
    assert result.index.to_list() == ["dcp_zoningdistricts", "dof_pts"]
    assert result.loc["dof_pts", "version"] == "20250101"


def test_get_file_contents(published_conn):
    contents = utils.get_file_contents(RELEASE, "build_metadata.json")

    assert json.loads(contents) == {"recipe": {"version": 1}}


def test_resource_exists(published_conn):
    assert published_conn.resource_exists("pluto", "25v1", "source_data_versions.csv")
    assert not published_conn.resource_exists("pluto", "25v1", "nonexistent.txt")

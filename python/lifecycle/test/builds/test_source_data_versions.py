from io import StringIO
from unittest.mock import MagicMock, patch

import pandas as pd
import pytest

from dcpy.lifecycle.builds.artifacts import builds, drafts, published

# The columns builds write, which the readers rename
SOURCE_DATA_VERSIONS_CSV = """schema_name,dataset_name,v,file_type,archive_date,url
dof_dtm,DOF's Digital Tax Map,20261113,pg_dump,2026-11-14,http://gis.nyc.gov/taxmap
dcp_zoningdistricts,NYC Zoning Districts,20261031,pg_dump,2026-11-01,https://example.com
"""


def read_from_build() -> pd.DataFrame:
    with patch.object(
        builds,
        "read_csv",
        side_effect=lambda *a, **kw: pd.read_csv(
            StringIO(SOURCE_DATA_VERSIONS_CSV), **kw
        ),
    ):
        return builds.get_source_data_versions("db-x", "my-build")


def read_from_published() -> pd.DataFrame:
    with patch.object(
        published,
        "read_csv",
        side_effect=lambda *a, **kw: pd.read_csv(
            StringIO(SOURCE_DATA_VERSIONS_CSV), **kw
        ),
    ):
        return published.get_source_data_versions("db-x", "2026-11-01")


def read_from_draft() -> pd.DataFrame:
    def pull_versioned(**kwargs) -> dict:
        path = kwargs["destination_path"] / "source_data_versions.csv"
        path.write_text(SOURCE_DATA_VERSIONS_CSV)
        return {"path": path}

    conn = MagicMock()
    conn.pull_versioned.side_effect = pull_versioned
    with patch.object(drafts, "get_drafts_default_connector", return_value=conn):
        return drafts.get_source_data_versions("db-x", "2026-11-01", "1")


@pytest.mark.parametrize("stage", ["build", "draft", "published"])
def test_source_data_versions_have_the_same_shape_from_every_stage(stage):
    df = {
        "build": read_from_build,
        "published": read_from_published,
        "draft": read_from_draft,
    }[stage]()

    assert df.index.name == "datalibrary_name"
    assert df.index.tolist() == ["dcp_zoningdistricts", "dof_dtm"]
    assert df.loc["dof_dtm", "version"] == "20261113"

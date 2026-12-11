import pandas as pd
import pytest

from dcpy.lifecycle.stores.models import BuildKey, DraftKey, PublishKey
from shared.utils import source_report

SOURCE_DATA_VERSIONS = pd.DataFrame(
    {"datalibrary_name": ["dof_dtm"], "version": ["20261113"]}
).set_index("datalibrary_name")


@pytest.mark.parametrize(
    "product_key",
    [
        BuildKey("db-x", "my-build"),
        DraftKey("db-x", "2026-11-01", "1"),
        PublishKey("db-x", "2026-11-01"),
    ],
    ids=["build", "draft", "published"],
)
def test_source_data_versions_from_every_stage(monkeypatch, product_key):
    for stage in ("builds", "drafts", "published"):
        monkeypatch.setattr(
            getattr(source_report, stage),
            "get_source_data_versions",
            lambda *args: SOURCE_DATA_VERSIONS,
        )
    assert source_report.get_source_data_versions(product_key).equals(
        SOURCE_DATA_VERSIONS
    )

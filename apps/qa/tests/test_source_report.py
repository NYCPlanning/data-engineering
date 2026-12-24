# test generation of source data reports
import pandas as pd
import pytest

from dcpy.lifecycle.stores.models import BuildKey, DraftKey, PublishKey
from shared.constants import DATASET_NAMES
from shared.utils import source_report
from shared.utils.source_report import (
    compare_source_data_columns,
    compare_source_data_row_count,
    get_source_data_versions,
    get_source_dataset_ids,
)

RELEASE = PublishKey(DATASET_NAMES["ztl"], "2023-04-01")
SOURCE = "dcp_zoningmapamendments"


@pytest.fixture
def ztl_release(published_store):
    published_store(
        RELEASE, {"source_data_versions.csv": "zoningtaxlots_source_data_versions.csv"}
    )


def test_get_source_data_versions(ztl_release):
    source_data_versions = get_source_data_versions(RELEASE)
    assert isinstance(source_data_versions, pd.DataFrame)
    assert source_data_versions.loc[SOURCE, "version"] == "20230404"


@pytest.mark.parametrize(
    "product_key",
    [
        BuildKey("db-x", "my-build"),
        DraftKey("db-x", "2026-11-01", "1"),
        PublishKey("db-x", "2026-11-01"),
    ],
    ids=["build", "draft", "published"],
)
def test_get_source_data_versions_from_every_stage(monkeypatch, product_key):
    source_data_versions = pd.DataFrame(
        {"datalibrary_name": ["dof_dtm"], "version": ["20261113"]}
    ).set_index("datalibrary_name")
    for stage in ("builds", "drafts", "published"):
        monkeypatch.setattr(
            getattr(source_report, stage),
            "get_source_data_versions",
            lambda *args: source_data_versions,
        )
    assert get_source_data_versions(product_key).equals(source_data_versions)


def test_get_source_dataset_ids(ztl_release):
    assert get_source_dataset_ids(RELEASE) == [
        "dcp_zoningdistricts",
        "dcp_zoningmapamendments",
        "dof_dtm",
    ]


class _Tables:
    """The two methods the comparisons call on a PostgresClient, over in-memory tables."""

    def __init__(self, tables: dict[str, tuple[list[str], int]]):
        self.tables = tables

    def get_table_columns(self, table_name):
        return self.tables[table_name][0]

    def get_table_row_count(self, table_name):
        return self.tables[table_name][1]


def _results():
    return {SOURCE: {"version_reference": "20230306", "version_qa": "20230404"}}


@pytest.mark.parametrize(
    "latest_columns, same", [(["id", "geom"], True), (["id", "geom", "x"], False)]
)
def test_compare_source_data_columns(latest_columns, same):
    pg_client = _Tables(
        {
            f"{SOURCE}_20230306": (["id", "geom"], 1),
            f"{SOURCE}_20230404": (latest_columns, 1),
        }
    )
    results = compare_source_data_columns(_results(), pg_client=pg_client)
    assert results[SOURCE]["same_columns"] is same


@pytest.mark.parametrize("latest_rows, same", [(10, True), (11, False)])
def test_compare_source_data_row_count(latest_rows, same):
    pg_client = _Tables(
        {
            f"{SOURCE}_20230306": (["id"], 10),
            f"{SOURCE}_20230404": (["id"], latest_rows),
        }
    )
    results = compare_source_data_row_count(_results(), pg_client=pg_client)
    assert results[SOURCE]["same_row_count"] is same

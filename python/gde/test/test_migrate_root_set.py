import json
from datetime import date, datetime, timezone

import pytest
from moto import mock_aws

from dcpy.gde import migrate_root_set as root_set
from dcpy.utils import s3

ENDPOINT = "https://do.test"


def _at(day: str) -> datetime:
    return datetime.fromisoformat(day).replace(tzinfo=timezone.utc)


def _metadata(*inputs: dict) -> str:
    return json.dumps({"recipe": {"inputs": {"datasets": list(inputs)}}})


# --- parsing ---------------------------------------------------------------------------------


def test_parse_build_metadata():
    text = _metadata(
        {"id": "dcp_colp", "version": "20260430", "source": "edm.recipes.datasets"},
        {"id": "dcp_pluto", "version": "26v2", "source": "edm.publishing.published"},
        {"id": "no_version"},
    )
    assert root_set.parse_build_metadata(text) == [
        root_set.InputRef("dcp_colp", "20260430", "edm.recipes.datasets"),
        root_set.InputRef("dcp_pluto", "26v2", "edm.publishing.published"),
    ]
    assert root_set.parse_build_metadata("{}") == []
    assert root_set.parse_build_metadata("not json") == []


@pytest.mark.parametrize(
    "text",
    [
        "schema_name,v\ndcp_colp,20260430\n",
        "schema_name,v,file_type\ndcp_colp,20260430,parquet\n",
        # dataset_name is a display name, not the id
        "schema_name,dataset_name,v,file_type,archive_date,url\n"
        "dcp_colp,City Owned and Leased Properties,20260430,parquet,2026-05-15,https://x\n",
        # the oldest files
        ",Schema,v\n0,dcp_colp,20260430\n",
    ],
)
def test_parse_source_data_versions(text):
    assert root_set.parse_source_data_versions(text) == [
        root_set.InputRef("dcp_colp", "20260430")
    ]


def test_inputs_union_and_sources():
    published = root_set.PublishedVersion(
        "db-pluto",
        "26v3",
        build_metadata=_metadata(
            {"id": "a", "version": "1", "source": "edm.recipes.datasets"},
            {"id": "b", "version": "1", "source": "edm.recipes"},
            {"id": "c", "version": "1"},
            {"id": "d", "version": "1", "source": "edm.publishing.published"},
            {"id": "e", "version": "1", "source": "bytes"},
        ),
        # d's row is dropped: build_metadata.json says it isn't from the recipes store
        source_data_versions=["schema_name,v\na,1\nd,1\nf,2\n"],
    )
    assert sorted((r.dataset_id, r.version) for r in root_set.inputs(published)) == [
        ("a", "1"),
        ("b", "1"),
        ("c", "1"),
        ("f", "2"),
    ]


# --- the set ---------------------------------------------------------------------------------

ARCHIVED = {
    "dcp_colp": {
        "20240101": _at("2024-01-02"),
        "20240601": _at("2024-06-02"),
        "20250101": _at("2025-01-02"),
    },
    "dcp_zoning": {"24a": _at("2024-03-01"), "24b": _at("2024-09-01")},
    "library_only": {"2019": _at("2019-01-01")},
}


def test_compute_published_inputs():
    published = [
        root_set.PublishedVersion(
            "db-colp",
            "2024-06-05",
            source_data_versions=["schema_name,v\ndcp_colp,20240601\ndcp_zoning,old\n"],
        ),
        root_set.PublishedVersion("db-colp", "2020-10-08"),
    ]
    found = root_set.compute(published, ARCHIVED, since=None)
    assert found.versions == {"dcp_colp": ["20240601"]}
    assert found.reasons[("dcp_colp", "20240601")] == {"db-colp/2024-06-05"}
    assert found.published_pairs == {("dcp_colp", "20240601")}
    assert found.untraceable == ["db-colp/2020-10-08"]
    assert found.unresolved == {("dcp_zoning", "old"): {"db-colp/2024-06-05"}}


def test_compute_since():
    found = root_set.compute([], ARCHIVED, since=date(2024, 6, 1))
    assert found.versions == {
        "dcp_colp": ["20240601", "20250101"],
        "dcp_zoning": ["24b"],
    }
    assert found.published_pairs == frozenset()


def test_compute_freshest_and_latest_of_templated():
    archived = {
        # 24b is the freshest; 24a was archived last (a re-ingest)
        "dcp_zoning": {"24a": _at("2024-12-01"), "24b": _at("2024-09-01")},
        "untemplated": {"1": _at("2020-01-01")},
    }
    found = root_set.compute(
        [], archived, since=None, templated={"dcp_zoning", "not_archived"}
    )
    assert found.reasons == {
        ("dcp_zoning", "24b"): {"freshest"},
        ("dcp_zoning", "24a"): {"latest"},
    }


def test_compute_undecidable_keeps_latest():
    archived = {"odd": {"x": _at("2024-01-01"), "y": _at("2024-02-01")}}
    found = root_set.compute([], archived, since=None, templated={"odd"})
    assert found.versions == {"odd": ["y"]}
    assert "odd" in found.undecidable


# --- gathering -------------------------------------------------------------------------------


@pytest.fixture
def client(monkeypatch):
    monkeypatch.setenv("AWS_DEFAULT_REGION", "us-east-1")
    monkeypatch.delenv("DCPY_S3_ENDPOINT_DENYLIST", raising=False)
    with mock_aws():
        c = s3.client(endpoint=ENDPOINT, access_key_id="x", secret_access_key="y")
        c.create_bucket(Bucket="publishing")
        c.create_bucket(Bucket="recipes")
        yield c


def _put(c, bucket, objects: dict[str, str | bytes], metadata=None):
    for key, body in objects.items():
        c.put_object(Bucket=bucket, Key=key, Body=body, Metadata=metadata or {})


def test_published_versions(client):
    _put(
        client,
        "publishing",
        {
            "db-pluto/publish/26v3/build_metadata.json": _metadata(
                {"id": "dcp_colp", "version": "20240601"}
            ),
            "db-pluto/publish/26v3/source_data_versions.csv": "schema_name,v\na,1\n",
            "db-pluto/publish/26v3/pluto.zip": "zip",
            "db-pluto/publish/latest/build_metadata.json": "{}",
            "db-template/publish/24Q2/attachments/source_data_versions.csv": "schema_name,v\nb,2\n",
            "db-template/publish/24Q1/version.txt": "24Q1",
            "db-template/draft/24Q3/1/build_metadata.json": "{}",
        },
    )
    found = root_set.published_versions(
        client, "publishing", ["db-pluto", "db-template"]
    )
    assert [p.name for p in found] == [
        "db-pluto/26v3",
        "db-template/24Q1",
        "db-template/24Q2",
    ]
    assert found[0].build_metadata and found[0].source_data_versions
    assert found[1].build_metadata is None and found[1].source_data_versions == []
    assert found[2].source_data_versions == ["schema_name,v\nb,2\n"]


def test_archived_versions_read_archive_dates(client):
    _put(
        client,
        "recipes",
        {
            # ingest: the run's timestamp in config.json
            "datasets/dcp_colp/20240601/config.json": json.dumps(
                {"run_details": {"timestamp": "2024-06-02T10:00:00-04:00"}}
            ),
            "datasets/dcp_colp/20240601/dcp_colp.parquet": "x",
            "datasets/dcp_colp/latest/config.json": "{}",
        },
    )
    # library: no config.json, a date-created stamp
    _put(
        client,
        "recipes",
        {"datasets/old/2019/old.sql": "x"},
        metadata={"date-created": "2019-03-04T00:00:00-05:00"},
    )
    # neither: LastModified
    _put(client, "recipes", {"datasets/bare/1/bare.sql": "x"})
    archived = root_set.archived_versions(client, "recipes")
    assert set(archived) == {"dcp_colp", "old", "bare"}
    assert archived["dcp_colp"] == {
        "20240601": datetime.fromisoformat("2024-06-02T10:00:00-04:00")
    }
    assert archived["old"]["2019"].date() == date(2019, 3, 4)
    assert archived["bare"]["1"].date() == datetime.now(timezone.utc).date()


def test_gather(client, tmp_path):
    _put(
        client,
        "publishing",
        {
            "db-colp/publish/2024-06-05/source_data_versions.csv": "schema_name,v\ndcp_colp,20240601\n"
        },
    )
    _put(
        client,
        "recipes",
        {
            "datasets/dcp_colp/20240601/config.json": json.dumps(
                {"run_details": {"timestamp": "2024-06-02T10:00:00"}}
            ),
            "datasets/dcp_colp/20240101/config.json": json.dumps(
                {"run_details": {"timestamp": "2024-01-02T10:00:00"}}
            ),
            "datasets/other/20240101/config.json": json.dumps(
                {"run_details": {"timestamp": "2024-01-02T10:00:00"}}
            ),
        },
    )
    (tmp_path / "other.yml").write_text("id: other\n")
    found, archived = root_set.gather(
        client,
        recipes_bucket="recipes",
        publishing_bucket="publishing",
        since=None,
        templates_dir=tmp_path,
        products=["db-colp"],
    )
    assert found.versions == {"dcp_colp": ["20240601"], "other": ["20240101"]}
    assert sum(len(v) for v in archived.values()) == 3

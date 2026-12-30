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


def test_inputs_prefer_build_metadata():
    record = root_set.BuildRecord(
        "db-pluto/publish/26v3/",
        "publish",
        build_metadata=_metadata(
            {"id": "a", "version": "1", "source": "edm.recipes.datasets"},
            {"id": "b", "version": "1", "source": "edm.recipes"},
            {"id": "c", "version": "1"},
            {"id": "d", "version": "1", "source": "edm.publishing.published"},
            {"id": "e", "version": "1", "source": "bytes"},
        ),
        # not read: build_metadata.json names inputs
        source_data_versions=["schema_name,v\nf,2\n"],
    )
    assert sorted((r.dataset_id, r.version) for r in root_set.inputs(record)) == [
        ("a", "1"),
        ("b", "1"),
        ("c", "1"),
    ]


def test_inputs_fall_back_to_source_data_versions():
    record = root_set.BuildRecord(
        "db-pluto/build/branch/",
        "build",
        build_metadata=json.dumps({"recipe": {"inputs": {}}}),
        source_data_versions=["schema_name,v\nf,2\nf,2\n", "schema_name,v\ng,3\n"],
    )
    assert sorted((r.dataset_id, r.version) for r in root_set.inputs(record)) == [
        ("f", "2"),
        ("g", "3"),
    ]


# --- the set ---------------------------------------------------------------------------------


def _archive(day: str, size: int = 10) -> root_set.Archive:
    return root_set.Archive(_at(day), size)


ARCHIVED = {
    "dcp_colp": {
        "20240101": _archive("2024-01-02"),
        "20240601": _archive("2024-06-02"),
        # a re-ingest of an older version, archived last: the latest
        "20231201": _archive("2025-01-02"),
    },
    "dcp_zoning": {"24a": _archive("2024-03-01"), "24b": _archive("2024-09-01")},
    "library_only": {"2019": _archive("2019-01-01")},
}


def _sdv(*pairs: tuple[str, str]) -> list[str]:
    return ["schema_name,v\n" + "".join(f"{d},{v}\n" for d, v in pairs)]


def test_compute():
    records = [
        root_set.BuildRecord(
            "db-colp/publish/2024-06-05/", "publish",
            source_data_versions=_sdv(("dcp_colp", "20240601"), ("dcp_zoning", "old")),
        ),
        root_set.BuildRecord("db-colp/publish/2020-10-08/", "publish"),
        # in flight: a draft and a build, never published
        root_set.BuildRecord(
            "db-cscl/draft/26d/2/", "draft", source_data_versions=_sdv(("dcp_zoning", "24a"))
        ),
        root_set.BuildRecord(
            "db-cscl/build/main/", "build", source_data_versions=_sdv(("dcp_colp", "20240101"))
        ),
        root_set.BuildRecord("db-cscl/build/empty/", "build"),
    ]  # fmt: skip
    found = root_set.compute(records, ARCHIVED)
    assert found.versions == {
        "dcp_colp": ["20231201", "20240101", "20240601"],
        "dcp_zoning": ["24a", "24b"],
        "library_only": ["2019"],
    }
    assert found.reasons[("dcp_colp", "20240601")] == {"db-colp/publish/2024-06-05/"}
    assert found.published_pairs == {("dcp_colp", "20240601")}
    assert found.build_used == {
        ("dcp_colp", "20240601"),
        ("dcp_zoning", "24a"),
        ("dcp_colp", "20240101"),
    }
    assert found.latest_only == {
        ("dcp_colp", "20231201"),
        ("dcp_zoning", "24b"),
        ("library_only", "2019"),
    }
    # only published versions without inputs are reported
    assert found.untraceable == ["db-colp/publish/2020-10-08"]
    assert found.unresolved == {("dcp_zoning", "old"): {"db-colp/publish/2024-06-05/"}}


RAW_TS = "2026-11-06T13:03:25.754366-05:00"
RAW = "edm.recipes.raw_datasets"


def test_raw_inputs_kept_apart():
    record = root_set.BuildRecord(
        "db-cscl/draft/26d/1/",
        "draft",
        build_metadata=_metadata(
            {"id": "dcp_cscl_gdb", "version": RAW_TS, "source": RAW},
            {"id": "dcp_cscl_gdb", "version": RAW_TS, "source": RAW},
            {"id": "dcp_colp", "version": "20240101", "source": "edm.recipes.datasets"},
        ),
    )
    assert root_set.raw_inputs(record) == [
        root_set.InputRef("dcp_cscl_gdb", RAW_TS, RAW)
    ]
    assert root_set.inputs(record) == [
        root_set.InputRef("dcp_colp", "20240101", "edm.recipes.datasets")
    ]
    found = root_set.compute([record], ARCHIVED)
    assert found.raw == {("dcp_cscl_gdb", RAW_TS): {"db-cscl/draft/26d/1/"}}
    # not a processed version: neither in the set nor unresolved
    assert ("dcp_cscl_gdb", RAW_TS) not in found.pairs
    assert ("dcp_cscl_gdb", RAW_TS) not in found.unresolved
    assert found.build_used == {("dcp_colp", "20240101")}


def test_recipe_raw_inputs():
    recipe = {
        "inputs": {
            "dataset_defaults": {"source": RAW},
            "datasets": [
                {"name": "dcp_cscl_gdb", "version": RAW_TS, "import_as": "a"},
                {"name": "dcp_cscl_gdb", "version": RAW_TS, "import_as": "b"},
                {
                    "name": "own_source",
                    "version": "1",
                    "source": "edm.recipes.datasets",
                },
                {"name": "unpinned"},
            ],
        }
    }
    assert root_set.recipe_raw_inputs(recipe) == [
        root_set.InputRef("dcp_cscl_gdb", RAW_TS, RAW)
    ]
    # a dataset's own source wins over the defaults
    recipe = {
        "inputs": {
            "datasets": [
                {"name": "a", "version": "1"},
                {"name": "b", "version": RAW_TS, "source": RAW},
            ]
        }
    }
    assert root_set.recipe_raw_inputs(recipe) == [root_set.InputRef("b", RAW_TS, RAW)]
    assert root_set.recipe_raw_inputs({}) == []


def test_pinned_raw_inputs(tmp_path):
    (tmp_path / "cscl").mkdir()
    (tmp_path / "cscl" / "recipe.yml").write_text(
        f"inputs:\n  dataset_defaults:\n    source: {RAW}\n"
        f"  datasets:\n  - name: dcp_cscl_gdb\n    version: '{RAW_TS}'\n"
    )
    (tmp_path / "templated").mkdir()
    (tmp_path / "templated" / "recipe.yml").write_text("version: {{ version }\n")
    (tmp_path / "plain").mkdir()
    (tmp_path / "plain" / "recipe.yml").write_text(
        "inputs:\n  datasets:\n  - name: dcp_colp\n    version: '1'\n"
    )
    pinned = root_set.pinned_raw_inputs(tmp_path)
    assert pinned == [
        (root_set.InputRef("dcp_cscl_gdb", RAW_TS, RAW), "cscl/recipe.yml")
    ]
    found = root_set.compute([], ARCHIVED, pinned)
    assert found.raw == {("dcp_cscl_gdb", RAW_TS): {"cscl/recipe.yml"}}


def test_pinned_inputs(tmp_path):
    (tmp_path / "ff").mkdir()
    (tmp_path / "ff" / "recipe.yml").write_text(
        "inputs:\n  dataset_defaults:\n    source: edm.recipes.datasets\n"
        "  datasets:\n"
        "  - name: dcp_pop_acs\n    version: '2024'\n"
        "  - name: fresh\n    version: freshest\n"
        "  - name: env\n    version: '1'\n    version_env_var: V\n"
        "  - name: templated\n    version: '{{ version }}'\n"
        "  - name: unversioned\n"
        f"  - name: raw\n    version: '{RAW_TS}'\n    source: {RAW}\n"
        "  - name: gone\n    version: '9'\n"
    )
    pinned = root_set.pinned_inputs(tmp_path)
    assert [(r.dataset_id, r.version) for r, _ in pinned] == [
        ("dcp_pop_acs", "2024"),
        ("gone", "9"),
    ]
    archived = {
        "dcp_pop_acs": {
            "2023": root_set.Archive(_at("2024-01-01"), 1),
            "2024": root_set.Archive(_at("2023-01-01"), 1),
        }
    }
    found = root_set.compute([], archived, pinned=pinned)
    assert found.reasons[("dcp_pop_acs", "2024")] == {"ff/recipe.yml"}
    assert found.unresolved == {("gone", "9"): {"ff/recipe.yml"}}
    assert ("dcp_pop_acs", "2024") not in found.build_used


def test_latest_ignores_last_modified_when_a_version_has_a_real_date():
    found = {
        "26a": root_set.Archive(_at("2026-01-01"), 1, "config"),
        "21b": root_set.Archive(_at("2026-10-19"), 1, "last_modified"),
        "19": root_set.Archive(_at("2019-01-01"), 1, "date_created"),
    }
    assert root_set.latest_version(found) == "26a"
    only_modified = {
        "1": root_set.Archive(_at("2026-10-19"), 1, "last_modified"),
        "2": root_set.Archive(_at("2026-10-20"), 1, "last_modified"),
    }
    assert root_set.latest_version(only_modified) == "2"


def test_latest_is_by_archive_date_with_naive_times():
    found = {
        "a": root_set.Archive(datetime(2024, 1, 1), 1),
        "b": root_set.Archive(_at("2023-01-01"), 1),
    }
    assert root_set.latest_version(found) == "a"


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


def test_build_records(client):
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
            "db-pluto/draft/26v4/1-init/source_data_versions.csv": "schema_name,v\nb,2\n",
            "db-pluto/draft/latest/x.csv": "x",
            "db-cscl/build/main/build_metadata.json": "{}",
            # the shallowest build_metadata.json is the record's
            "db-cscl/build/main/sub/build_metadata.json": "nested",
            "db-cscl/build/main/sub/source_data_versions.csv": "schema_name,v\nc,3\n",
            "builds/db-template/20261201T0000-24Q3/build/build_metadata.json": "{}",
            "db-template/publish/24Q2/attachments/source_data_versions.csv": "schema_name,v\nb,2\n",
            "db-template/main/source_data_versions.csv": "not a record",
            "db-other/build/x/build_metadata.json": "not a prefix we read",
        },
    )
    found = root_set.build_records(
        client, "publishing", ["db-pluto", "db-template", "db-cscl"]
    )
    by_folder = {r.folder: r for r in found}
    assert {f: r.kind for f, r in by_folder.items()} == {
        "builds/db-template/20261201T0000-24Q3/": "build",
        "db-cscl/build/main/": "build",
        "db-pluto/draft/26v4/1-init/": "draft",
        "db-pluto/publish/26v3/": "publish",
        "db-template/publish/24Q2/": "publish",
    }
    assert by_folder["db-cscl/build/main/"].build_metadata == "{}"
    assert by_folder["db-cscl/build/main/"].source_data_versions == [
        "schema_name,v\nc,3\n"
    ]
    assert by_folder["db-template/publish/24Q2/"].source_data_versions == [
        "schema_name,v\nb,2\n"
    ]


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
        "20240601": root_set.Archive(
            datetime.fromisoformat("2024-06-02T10:00:00-04:00"),
            len("x")
            + len(
                json.dumps({"run_details": {"timestamp": "2024-06-02T10:00:00-04:00"}})
            ),
        )
    }
    assert archived["old"]["2019"].archived_at.date() == date(2019, 3, 4)
    assert archived["old"]["2019"].dated_by == "date_created"
    assert archived["bare"]["1"].archived_at.date() == datetime.now(timezone.utc).date()
    assert archived["bare"]["1"].dated_by == "last_modified"


def test_gather(client, tmp_path):
    _put(
        client,
        "publishing",
        {
            "db-colp/publish/2024-06-05/source_data_versions.csv": "schema_name,v\ndcp_colp,20240101\n"
        },
    )
    _put(
        client,
        "recipes",
        {
            f"datasets/{d}/{v}/config.json": json.dumps(
                {"run_details": {"timestamp": f"{at}T10:00:00"}}
            )
            for d, v, at in (
                ("dcp_colp", "20240101", "2024-01-02"),
                ("dcp_colp", "20240601", "2024-06-02"),
                ("dcp_colp", "20231201", "2023-12-02"),
                ("other", "20240101", "2024-01-02"),
            )
        },
    )
    found, archived = root_set.gather(
        client,
        recipes_bucket="recipes",
        publishing_bucket="publishing",
        prefixes=["db-colp"],
        products_dir=tmp_path,
    )
    assert found.versions == {
        "dcp_colp": ["20240101", "20240601"],
        "other": ["20240101"],
    }
    assert sum(len(v) for v in archived.values()) == 4

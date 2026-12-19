import json
from datetime import date, datetime, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest
from moto import mock_aws
from typer.testing import CliRunner

from dcpy import configuration
from dcpy.gde import migrate_do_to_azure as migrate
from dcpy.utils import s3

# Hosts moto answers for (conftest's MOTO_S3_CUSTOM_ENDPOINTS): one stands in for DigitalOcean,
# the other for the gateway.
SOURCE_ENDPOINT = "https://do.test"
DEST_ENDPOINT = "https://az.test"


@pytest.fixture
def endpoints(monkeypatch):
    """Source and destination credentials, under the names the CLI reads."""
    for name in (
        "DCPY_S3_ENDPOINT_DENYLIST",
        "AZ_S3_CA_BUNDLE",
        "AZ_RECIPES_BUCKET",
        "AZ_PUBLISHING_BUCKET",
        "AZ_RECIPES_BUCKET_ROOT_FOLDER",
        "RECIPES_BUCKET_ROOT_FOLDER",
    ):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("AWS_DEFAULT_REGION", "us-east-1")
    monkeypatch.setenv("AWS_S3_ENDPOINT", SOURCE_ENDPOINT)
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "do-key")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "do-secret")
    monkeypatch.setenv("AZ_S3_ENDPOINT", DEST_ENDPOINT)
    monkeypatch.setenv("AZ_S3_ACCESS_KEY_ID", "az-key")
    monkeypatch.setenv("AZ_S3_SECRET_ACCESS_KEY", "az-secret")


# Moto keeps one set of buckets for both endpoints, so the "DigitalOcean" buckets get their
# own names.
BUCKETS = migrate.Buckets(
    source_recipes="do-recipes",
    source_private="do-private",
    source_publishing="do-publishing",
    dest_recipes="recipes",
    dest_publishing="products",
)
BUCKET_ARGS = [
    "--source-recipes-bucket", BUCKETS.source_recipes,
    "--source-private-bucket", BUCKETS.source_private,
    "--source-publishing-bucket", BUCKETS.source_publishing,
]  # fmt: skip

TEMPLATES = {
    "dcp_projects.yml": """
id: dcp_projects
ingestion:
  source:
    type: inbox
    key: zap/{{ version }}/dcp_projects/dcp_projects_internal.csv
""",
    "dob_cofos.yml": """
id: dob_cofos
ingestion:
  source:
    type: inbox
    key: dob_cofos/{{ version }}/dob_cofos.csv
""",
    # Not valid YAML before jinja renders it: read with the regex fallback.
    "dcp_projectbbls_cy.yml": """
id: dcp_projectbbls_cy
ingestion:
  source:
    type: inbox
    key: dcp/dcp_projectbbls_cy/{{ version }}/Multiple BBL {{ version }} CDBG.xlsx
  file_format:
    sheet_name: {{ version }} CDBG
""",
}

SOURCE_OBJECTS = {
    BUCKETS.source_recipes: {
        "datasets/dpr_parks/20240101/dpr_parks.parquet": b"old parks",
        "datasets/dpr_parks/20250101/dpr_parks.parquet": b"new parks!",
        "datasets/dpr_parks/20250101/config.json": b'{"id": "dpr_parks", "version": "20250101"}',
        "datasets/dpr_parks/latest/dpr_parks.parquet": b"new parks!",
        "datasets/dpr_parks/latest/config.json": b'{"id": "dpr_parks", "version": "20250101"}',
        "datasets/dcp_mappluto/24v1/dcp_mappluto.sql": b"pluto",
        "raw/dpr_parks/20240101T000000/parks.zip": b"raw-old",
        "raw/dpr_parks/20250101T000000/parks.zip": b"raw-new",
        "inbox/dcp/dcp_projectbbls_cy/2024/Multiple BBL 2024 CDBG.xlsx": b"xlsx",
        "inbox/dcp/someone_elses_file.csv": b"stray",
        "library/old_stuff.txt": b"not mapped",
    },
    BUCKETS.source_private: {
        "datasets/dcp_zoning_private/20250101/file.parquet": b"private",
        "datasets/dcp_zoning_private/latest/file.parquet": b"private",
        "db-zap/20250101/dcp_projects/dcp_projects_internal.csv": b"zap",
        "db-zap/20250101/dcp_projects/notes.txt": b"not read",
        "dob_cofos/2025-06/dob_cofos.csv": b"cofos",
        # A template reads it (`latest` fills {{ version }}), and it's still never copied.
        "dob_cofos/latest/dob_cofos.csv": b"cofos",
    },
    BUCKETS.source_publishing: {
        "db-pluto/publish/24v1/pluto.zip": b"pluto zip",
        "db-pluto/publish/latest/pluto.zip": b"pluto zip",
        "db-facilities/draft/25v1/1-init/facdb.csv": b"facdb",
        "db-facilities/draft/latest/facdb.csv": b"facdb",
        # Disposable: never copied.
        "db-pluto/build/my-branch/pluto.zip": b"build",
        "db-pluto/plan/my-branch/recipe.lock.yml": b"plan",
        # Outside the layout: copied (db-* folders renamed), and reported.
        "gru/qaqc/report.csv": b"gru",
        # Retired: never copied, and reported.
        "db-checkbook/publish/test/x.csv": b"checkbook",
    },
}


@pytest.fixture
def templates(tmp_path: Path) -> Path:
    folder = tmp_path / "templates"
    folder.mkdir()
    for name, text in TEMPLATES.items():
        (folder / name).write_text(text)
    return folder


@pytest.fixture
def stores(endpoints):
    """A fake DigitalOcean (do.test) and gateway (az.test), with source data."""
    with mock_aws():
        source = s3.client(endpoint=SOURCE_ENDPOINT)
        dest = s3.client(
            endpoint=DEST_ENDPOINT,
            access_key_id="az-key",
            secret_access_key="az-secret",
        )
        for bucket, objects in SOURCE_OBJECTS.items():
            source.create_bucket(Bucket=bucket)
            for key, body in objects.items():
                source.put_object(
                    Bucket=bucket,
                    Key=key,
                    Body=body,
                    ContentType="application/x-test",
                    Metadata={"date-created": "2024-01-01T00:00:00-05:00"}
                    if "20240101" in key
                    else {"run-url": "https://example.test/run/1"},
                )
        for bucket in (BUCKETS.dest_recipes, BUCKETS.dest_publishing):
            dest.create_bucket(Bucket=bucket)
        yield source, dest


def _areas():
    return migrate.mapping(BUCKETS, "ingest")


def _plan(stores, templates, **selection):
    return _full_plan(stores, templates, **selection).items


def _full_plan(stores, templates, *, catalog=None, trust_catalog=False, **selection):
    source, dest = stores
    return migrate.plan(
        source,
        dest,
        _areas(),
        migrate.Selection(**selection),
        migrate.inbox_sources(templates),
        workers=2,
        catalog=catalog,
        trust_catalog=trust_catalog,
    )


def _keys(bucket: str, prefix: str = "") -> list[str]:
    dest = s3.client(endpoint=DEST_ENDPOINT, access_key_id="x", secret_access_key="y")
    response = dest.list_objects_v2(Bucket=bucket, Prefix=prefix)
    return sorted(o["Key"] for o in response.get("Contents", []))


def run(templates: Path, *args: str):
    return CliRunner().invoke(
        migrate.app,
        [
            "copy",
            *BUCKET_ARGS,
            "--templates-dir",
            str(templates),
            "--workers",
            "2",
            *args,
        ],
    )


# --- mapping ---------------------------------------------------------------------------------


@pytest.mark.parametrize(
    "area, source_key, dest_bucket, dest_key",
    [
        ("datasets", "datasets/dpr_parks/20250101/a.parquet", "recipes", "ingest/datasets/dpr_parks/20250101/a.parquet"),
        ("raw", "raw/dpr_parks/20250101T000000/a.zip", "recipes", "ingest/raw/dpr_parks/20250101T000000/a.zip"),
        ("private", "datasets/dcp_zoning_private/1/a.parquet", "recipes", "inbox/dcp_zoning_private/1/a.parquet"),
        ("inbox", "db-zap/20250101/dcp_projects/a.csv", "recipes", "inbox/zap/20250101/dcp_projects/a.csv"),
        ("inbox", "dob_cofos/2025-06/a.csv", "recipes", "inbox/dob_cofos/2025-06/a.csv"),
        ("recipes_inbox", "inbox/dcp/x/2024/a.xlsx", "recipes", "inbox/dcp/x/2024/a.xlsx"),
        ("publishing", "db-pluto/publish/24v1/pluto.zip", "products", "pluto/24v1/published/build/pluto.zip"),
        ("publishing", "db-pluto/draft/24v1/2-fix/gis/a.zip", "products", "pluto/24v1/draft/2-fix/build/gis/a.zip"),
        ("publishing", "db-eddt/publish/2023/a.csv", "products", "edde/2023/published/build/a.csv"),
        ("publishing", "db-ceqr/publish/2024/a.csv", "products", "ceqr/2024/published/build/a.csv"),
        ("publishing", "gru/qaqc/report.csv", "products", "gru/qaqc/report.csv"),
        ("publishing", "db-pluto/publish/notes.txt", "products", "pluto/publish/notes.txt"),
        ("publishing", "db-gru-qaqc/24a/x.csv", "products", "gru-qaqc/24a/x.csv"),
    ],
)  # fmt: skip
def test_mapping(area, source_key, dest_bucket, dest_key):
    row = migrate.mapping(migrate.Buckets(), "ingest")[area]
    assert row.dest_bucket == dest_bucket
    assert migrate.dest_key(row, source_key) == dest_key


def test_mapping_source_buckets():
    areas = migrate.mapping(migrate.Buckets(), "ingest")
    assert {n: a.source_bucket for n, a in areas.items()} == {
        "datasets": "edm-recipes",
        "raw": "edm-recipes",
        "private": "edm-private",
        "inbox": "edm-private",
        "recipes_inbox": "edm-recipes",
        "publishing": "edm-publishing",
    }


def test_mapping_root_folders_follow_arguments():
    areas = migrate.mapping(migrate.Buckets(), "/azure/")
    assert (
        migrate.dest_key(areas["datasets"], "datasets/a/1/f") == "azure/datasets/a/1/f"
    )
    # The inbox doesn't move with the root folder; db-zap/ is zap/ on Azure.
    assert migrate.dest_key(areas["inbox"], "db-zap/f") == "inbox/zap/f"


def test_dest_key_outside_area():
    with pytest.raises(ValueError):
        migrate.dest_key(_areas()["datasets"], "raw/a/1/f")


def test_root_folders_from_env(monkeypatch):
    for name in ("AZ_RECIPES_BUCKET_ROOT_FOLDER", "RECIPES_BUCKET_ROOT_FOLDER"):
        monkeypatch.delenv(name, raising=False)
    assert migrate.recipes_root_folder_from_env() == "ingest"
    monkeypatch.setenv("RECIPES_BUCKET_ROOT_FOLDER", "shared")
    assert migrate.recipes_root_folder_from_env() == "shared"
    monkeypatch.setenv("AZ_RECIPES_BUCKET_ROOT_FOLDER", "az")
    assert migrate.recipes_root_folder_from_env() == "az"


def test_inbox_sources(templates):
    sources = {s.template_id: s for s in migrate.inbox_sources(templates)}
    assert set(sources) == {"dcp_projects", "dob_cofos", "dcp_projectbbls_cy"}
    # Keys are relative to the inbox, as templates name them.
    zap = sources["dcp_projects"]
    assert zap.static_prefix == "zap/"
    assert zap.matches("zap/20250101/dcp_projects/dcp_projects_internal.csv")
    assert not zap.matches("zap/20250101/dcp_projects/notes.txt")
    cdbg = sources["dcp_projectbbls_cy"]
    assert cdbg.matches("dcp/dcp_projectbbls_cy/2024/Multiple BBL 2024 CDBG.xlsx")


def test_area_sources_have_digitalocean_keys(templates):
    sources = migrate.inbox_sources(templates)
    area = _areas()["inbox"]
    private = {s.template_id: s for s in migrate.area_sources(area, sources)}
    key = "db-zap/20250101/dcp_projects/dcp_projects_internal.csv"
    assert private["dcp_projects"].static_prefix == "db-zap/"
    assert private["dcp_projects"].matches(key)
    # The template reads the file where the migration puts it, relative to the inbox.
    dest = migrate.dest_key(area, key)
    assert dest == "inbox/zap/20250101/dcp_projects/dcp_projects_internal.csv"
    assert any(s.matches(dest.removeprefix(migrate.INBOX_FOLDER)) for s in sources)
    recipes_inbox = _areas()["recipes_inbox"]
    in_recipes = {
        s.template_id: s for s in migrate.area_sources(recipes_inbox, sources)
    }
    assert in_recipes["dob_cofos"].static_prefix == "inbox/dob_cofos/"


REAL_TEMPLATES = configuration.PROJECT_ROOT_PATH / "ingest_templates"


def test_real_templates_parse():
    sources = migrate.inbox_sources(REAL_TEMPLATES)
    private = migrate.area_sources(_areas()["inbox"], sources)
    assert "dob_cofos" in {s.template_id for s in private}
    # Keys are relative to the inbox, and Azure has no db-* folders.
    assert not any(s.key_template.startswith(("inbox/", "db-")) for s in sources)


def test_no_template_names_a_bucket():
    """Azure's buckets aren't DigitalOcean's: templates read the inbox (`type: inbox`)."""
    named = [
        p.name
        for p in REAL_TEMPLATES.glob("*.yml")
        if "bucket:" in p.read_text() or "edm-recipes/" in p.read_text()
    ]
    assert named == []


# --- selection -------------------------------------------------------------------------------


def _selected(items, area=None):
    return sorted(i.source.key for i in items if area is None or i.source.area == area)


def test_select_everything(stores, templates):
    items = _plan(stores, templates)
    assert _selected(items, "datasets") == sorted(
        k
        for k in SOURCE_OBJECTS["do-recipes"]
        if k.startswith("datasets/") and "/latest/" not in k
    )
    assert _selected(items, "private") == [
        "datasets/dcp_zoning_private/20250101/file.parquet"
    ]
    # Only what templates read; private datasets/ belongs to its own area.
    assert _selected(items, "inbox") == [
        "db-zap/20250101/dcp_projects/dcp_projects_internal.csv",
        "dob_cofos/2025-06/dob_cofos.csv",
    ]
    assert _selected(items, "recipes_inbox") == [
        "inbox/dcp/dcp_projectbbls_cy/2024/Multiple BBL 2024 CDBG.xlsx"
    ]
    assert _selected(items, "publishing") == [
        "db-facilities/draft/25v1/1-init/facdb.csv",
        "db-pluto/publish/24v1/pluto.zip",
        "gru/qaqc/report.csv",
    ]
    assert "library/old_stuff.txt" not in _selected(items)
    assert {i.status for i in items} == {"copy"}


def test_unmatched_inbox_files_are_reported(stores, templates):
    source, dest = stores
    unmatched: dict = {}
    migrate.plan(
        source,
        dest,
        _areas(),
        migrate.Selection(areas=("inbox", "recipes_inbox")),
        migrate.inbox_sources(templates),
        unmatched=unmatched,
    )
    assert unmatched["inbox"].sample == ["db-zap/20250101/dcp_projects/notes.txt"]
    assert unmatched["recipes_inbox"].sample == ["inbox/dcp/someone_elses_file.csv"]


def test_include_unmatched_inbox(stores, templates):
    items = _plan(stores, templates, areas=("inbox",), include_unmatched_inbox=True)
    assert "db-zap/20250101/dcp_projects/notes.txt" in _selected(items)
    assert not any(k.startswith("datasets/") for k in _selected(items))


@pytest.mark.parametrize("pattern", ["dpr_parks", "dpr_*"])
def test_select_by_dataset(stores, templates, pattern):
    items = _plan(stores, templates, areas=("datasets", "raw"), datasets=(pattern,))
    assert {i.source.dataset_id for i in items} == {"dpr_parks"}
    assert len(_selected(items, "raw")) == 2


def test_select_inbox_by_template_id(stores, templates):
    items = _plan(stores, templates, datasets=("dob_cofos",))
    assert _selected(items) == ["dob_cofos/2025-06/dob_cofos.csv"]


def test_select_publishing_by_product(stores, templates):
    items = _plan(stores, templates, areas=("publishing",), datasets=("db-pluto",))
    assert _selected(items) == ["db-pluto/publish/24v1/pluto.zip"]


@pytest.mark.parametrize(
    "key, kind, mapped",
    [
        ("pluto/publish/25v1/x.zip", "layout", "pluto/25v1/published/build/x.zip"),
        (
            "pluto/draft/25v1/2-fix/x.zip",
            "layout",
            "pluto/25v1/draft/2-fix/build/x.zip",
        ),
        ("pluto/publish/25v1/", "layout", "pluto/25v1/published/build/"),
        ("pluto/build/my-branch/x.zip", "skip", None),
        ("pluto/plan/my-branch/recipe.lock.yml", "skip", None),
        ("pluto/publish/latest/x.zip", "skip", None),
        ("pluto/draft/latest/1/x.zip", "skip", None),
        ("gru/qaqc/report.csv", "other", None),
        ("pluto/publish/x.zip", "other", None),  # no version folder
        ("pluto/draft/25v1/x.zip", "other", None),  # no revision folder
        ("README.md", "other", None),
        ("db-kpdb/publish/2026-10-01/x.zip", "layout", "knownprojects/2026-10-01/published/build/x.zip"),
        ("db-checkbook/publish/test/x.csv", "skip", None),
        ("db-community-profiles/output/x.csv", "skip", None),
        ("db-gru-qaqc/24a/x.csv", "other", None),
    ],
)  # fmt: skip
def test_publishing_key(key, kind, mapped):
    assert migrate.publishing_key(key) == (kind, mapped)


def test_publishing_outside_layout_reported(stores, templates):
    plan = _full_plan(stores, templates, areas=("publishing",))
    assert plan.publishing_skipped == 2
    assert plan.publishing_other == {"gru/qaqc/": (1, 3)}
    result = run(templates, "-a", "publishing")
    assert result.exit_code == 0, result.output
    assert "Publishing build/ and plan/: 2 objects, not copied." in result.output
    assert (
        "Publishing outside the layout, copied with db-* folders renamed (1 prefix(es)):"
        in result.output
    )
    assert "gru/qaqc/" in result.output
    assert "db-pluto/build" not in result.output
    assert plan.publishing_retired == {"db-checkbook/": (1, 9)}
    assert "Publishing, retired products, not copied:" in result.output
    assert "db-checkbook/" in result.output


def test_datasets_file(tmp_path):
    path = tmp_path / "ids.txt"
    path.write_text("dpr_parks\n\n# a comment\ndcp_*  # trailing\n")
    assert migrate.read_datasets_file(path) == ["dpr_parks", "dcp_*"]


def test_latest_folders_never_copied(stores, templates):
    """Azure has no pointer folders: no `latest/` in any area, even one a template reads."""
    plan = _full_plan(stores, templates, include_unmatched_inbox=True)
    assert not [i.source.key for i in plan.items if "/latest/" in f"/{i.source.key}"]
    assert not [i.dest_key for i in plan.items if "/latest/" in f"/{i.dest_key}"]
    # The versions beside them are still copied.
    assert {"dpr_parks", "dcp_zoning_private", "db-pluto", "db-facilities"} <= {
        i.source.dataset_id for i in plan.items
    }


def test_latest_folders_never_copied_by_execute(stores, templates):
    result = run(templates, "--execute", "--include-unmatched-inbox")
    assert result.exit_code == 0, result.output
    for bucket in ("recipes", "products"):
        keys = _keys(bucket)
        assert keys
        assert not [k for k in keys if "/latest/" in f"/{k}"]


@pytest.mark.parametrize(
    "area, key, skipped",
    [
        ("datasets", "datasets/a/latest/config.json", True),
        ("datasets", "datasets/a/20250101/config.json", False),
        ("datasets", "datasets/latest/20250101/config.json", True),
        ("datasets", "datasets/a/20250101/latest", False),  # a file named latest
        ("publishing", "db-pluto/publish/latest/pluto.zip", True),
        ("publishing", "db-pluto/draft/latest/1-fix/pluto.zip", True),
        ("publishing", "db-pluto/publish/24v1/pluto.zip", False),
        ("inbox", "dob_cofos/latest/dob_cofos.csv", True),
    ],
)
def test_in_latest_folder(area, key, skipped):
    assert migrate.in_latest_folder(_areas()[area], key) is skipped


def test_versions_since():
    area = _areas()["datasets"]

    def obj(version, day):
        return migrate.SourceObject(
            area="datasets",
            key=f"datasets/a/{version}/f",
            size=1,
            etag="e",
            last_modified=datetime(2025, 1, day, tzinfo=timezone.utc),
            dataset_id="a",
            version=version,
        )

    objects = [obj("v1", 1), obj("v2", 10)]
    selection = migrate.Selection(versions_since=date(2025, 1, 5))
    kept = migrate.filter_versions(None, area, objects, selection, workers=1)
    assert [o.version for o in kept] == ["v2"]


# --- dry run and execute ---------------------------------------------------------------------


def test_dry_run_copies_nothing(stores, templates):
    result = run(templates)
    assert result.exit_code == 0, result.output
    assert "Dry run: nothing copied" in result.output
    assert "Total to copy:" in result.output
    assert "do-recipes/datasets/dpr_parks/" in result.output
    assert "-> recipes/ingest/datasets/" in result.output
    assert _keys("recipes") == []
    assert _keys("products") == []


def test_execute_copies_with_azure_metadata(stores, templates):
    source, dest = stores
    result = run(templates, "--execute")
    assert result.exit_code == 0, result.output

    assert "ingest/datasets/dpr_parks/20250101/dpr_parks.parquet" in _keys("recipes")
    assert "inbox/dcp_zoning_private/20250101/file.parquet" in _keys("recipes")  # fmt: skip
    assert "ingest/raw/dpr_parks/20240101T000000/parks.zip" in _keys("recipes")
    assert "inbox/zap/20250101/dcp_projects/dcp_projects_internal.csv" in _keys("recipes")  # fmt: skip
    assert "inbox/dcp/dcp_projectbbls_cy/2024/Multiple BBL 2024 CDBG.xlsx" in _keys("recipes")  # fmt: skip
    assert _keys("products") == [
        "facilities/25v1/draft/1-init/build/facdb.csv",
        "gru/qaqc/report.csv",
        "pluto/24v1/published/build/pluto.zip",
    ]

    # date-created renamed, value kept
    old = dest.get_object(
        Bucket="recipes", Key="ingest/datasets/dpr_parks/20240101/dpr_parks.parquet"
    )
    assert old["Body"].read() == b"old parks"
    assert old["ContentType"] == "application/x-test"
    assert old["Metadata"]["date_created"] == "2024-01-01T00:00:00-05:00"
    assert "date-created" not in old["Metadata"]

    # run-url renamed; date_created backfilled from DigitalOcean's LastModified
    key = "datasets/dpr_parks/20250101/dpr_parks.parquet"
    new = dest.get_object(Bucket="recipes", Key=f"ingest/{key}")
    original = source.head_object(Bucket="do-recipes", Key=key)
    assert new["Metadata"]["run_url"] == "https://example.test/run/1"
    assert (
        new["Metadata"]["date_created"]
        == original["LastModified"].astimezone(ZoneInfo("America/New_York")).isoformat()
    )
    assert new["Metadata"][migrate.SOURCE_ETAG] == original["ETag"].strip('"')


def test_rerun_skips_present_objects(stores, templates):
    source, dest = stores
    assert run(templates, "--execute").exit_code == 0
    items = _plan(stores, templates)
    assert {i.status for i in items} == {"present"}
    result = run(templates, "--execute")
    assert "Total to copy: 0 objects" in result.output


def test_resumes_after_partial_copy(stores, templates):
    assert (
        run(templates, "--execute", "-a", "datasets", "-d", "dpr_parks").exit_code == 0
    )
    items = _plan(stores, templates, areas=("datasets",))
    assert {i.source.dataset_id for i in items if i.status == "copy"} == {
        "dcp_mappluto"
    }


def test_conflicts_left_alone_without_overwrite(stores, templates):
    source, dest = stores
    key = "ingest/datasets/dcp_mappluto/24v1/dcp_mappluto.sql"
    dest.put_object(Bucket="recipes", Key=key, Body=b"something else")
    result = run(templates, "--execute", "-a", "datasets")
    assert result.exit_code == 0, result.output
    assert "Conflicts" in result.output
    assert dest.get_object(Bucket="recipes", Key=key)["Body"].read() == b"something else"  # fmt: skip

    assert run(templates, "--execute", "-a", "datasets", "--overwrite").exit_code == 0
    assert dest.get_object(Bucket="recipes", Key=key)["Body"].read() == b"pluto"


def test_verify_checks_stored_source_etag(stores, templates):
    source, dest = stores
    assert (
        run(templates, "--execute", "-a", "datasets", "-d", "dpr_parks").exit_code == 0
    )
    key = "ingest/datasets/dpr_parks/20250101/dpr_parks.parquet"
    # Same size, different bytes, as a copy made some other way might be.
    dest.put_object(Bucket="recipes", Key=key, Body=b"new parks?", Metadata={migrate.SOURCE_ETAG: "x"})  # fmt: skip
    config = "ingest/datasets/dpr_parks/20250101/config.json"
    body = dest.get_object(Bucket="recipes", Key=config)["Body"].read()
    dest.put_object(Bucket="recipes", Key=config, Body=body)  # no source_etag

    source_client, dest_client = stores
    items = migrate.plan(
        source_client,
        dest_client,
        _areas(),
        migrate.Selection(areas=("datasets",), datasets=("dpr_parks",)),
        [],
        verify=True,
    ).items
    status = {i.dest_key: i.status for i in items}
    assert status[key] == "conflict"
    assert status[config] == "unverified"
    assert status["ingest/datasets/dpr_parks/20240101/dpr_parks.parquet"] == "present"


def test_multipart_copy_streams_large_objects(stores, templates):
    source, dest = stores
    body = b"x" * (6 * 1024 * 1024)
    source.put_object(Bucket="do-recipes", Key="datasets/big/1/big.bin", Body=body)
    result = run(templates, "--execute", "-a", "datasets", "-d", "big", "--part-size-mb", "5")  # fmt: skip
    assert result.exit_code == 0, result.output
    copied = dest.get_object(Bucket="recipes", Key="ingest/datasets/big/1/big.bin")
    assert copied["Body"].read() == body
    assert "-" in copied["ETag"]  # multipart
    assert "date_created" in copied["Metadata"]


# --- clients and the denylist ----------------------------------------------------------------


def test_denylist_blocking_source_fails_clearly(stores, templates, monkeypatch):
    monkeypatch.setenv("DCPY_S3_ENDPOINT_DENYLIST", "do.test")
    result = run(templates)
    assert result.exit_code == 2
    assert "unset DCPY_S3_ENDPOINT_DENYLIST" in result.output
    assert "do-secret" not in result.output


def test_denylist_blocking_destination_fails(stores, templates, monkeypatch):
    monkeypatch.setenv("DCPY_S3_ENDPOINT_DENYLIST", "az.test")
    result = run(templates)
    assert result.exit_code == 2
    assert "denied" in result.output


def test_unrelated_denylist_is_fine(stores, templates, monkeypatch):
    monkeypatch.setenv("DCPY_S3_ENDPOINT_DENYLIST", "nyc3.digitaloceanspaces.com")
    assert run(templates).exit_code == 0


def test_same_source_and_destination_refused(endpoints, monkeypatch):
    monkeypatch.setenv("AZ_S3_ENDPOINT", SOURCE_ENDPOINT)
    with pytest.raises(migrate.MigrationConfigError, match="same host"):
        migrate.clients(None, None)


def test_missing_destination_credentials(endpoints, monkeypatch):
    monkeypatch.delenv("AZ_S3_SECRET_ACCESS_KEY")
    with pytest.raises(migrate.MigrationConfigError, match="AZ_S3_SECRET_ACCESS_KEY"):
        migrate.clients(None, None)


def test_ca_bundle_only_for_destination(endpoints, monkeypatch):
    seen = []
    monkeypatch.setattr(
        migrate.s3, "client", lambda **kwargs: seen.append(kwargs) or kwargs
    )
    migrate.clients(None, "/etc/city-ca.pem")
    source, dest = seen
    assert source.get("verify") is None
    assert dest["verify"] == "/etc/city-ca.pem"
    assert dest["endpoint"] == DEST_ENDPOINT


# --- reruns: folders, markers, conflicts -----------------------------------------------------


def _put(client, bucket: str, objects: dict[str, bytes], metadata=None) -> None:
    for key, body in objects.items():
        client.put_object(Bucket=bucket, Key=key, Body=body, Metadata=metadata or {})


def _config(version: str, timestamp: str | None = None) -> bytes:
    config: dict = {"id": "dpr_parks", "version": version}
    if timestamp:
        config["run_details"] = {"timestamp": timestamp}
    return json.dumps(config).encode()


def _body(key: str, bucket: str = "recipes") -> bytes:
    dest = s3.client(endpoint=DEST_ENDPOINT, access_key_id="x", secret_access_key="y")
    return dest.get_object(Bucket=bucket, Key=key)["Body"].read()


# A version folder with several files; config.json is the biggest, so largest-first alone
# would send it first.
MULTI = {
    "datasets/multi/1/config.json": b'{"id": "multi", "version": "1", "pad": "' + b"x" * 200 + b'"}',
    **{f"datasets/multi/1/part{n}.parquet": b"p" * (10 + n) for n in range(6)},
}  # fmt: skip


@pytest.fixture
def record_copies(monkeypatch):
    """Dest keys in the order copies finished, and a set of source keys to fail."""
    copied: list[str] = []
    fail: set[str] = set()
    original = migrate.copy_one

    def recording(source, dest, areas, item, config, attempts=3):
        if item.source.key in fail:
            raise RuntimeError("interrupted")
        original(source, dest, areas, item, config, attempts=1)
        copied.append(item.dest_key)

    monkeypatch.setattr(migrate, "copy_one", recording)
    return copied, fail


def test_config_json_copied_last(stores, templates, record_copies):
    source, dest = stores
    copied, _ = record_copies
    _put(source, "do-recipes", MULTI)
    _put(
        source,
        "do-publishing",
        {
            "db-pluto/publish/25v1/build_metadata.json": b"{}",
            "db-pluto/publish/25v1/pluto.zip": b"z" * 50,
            "db-pluto/publish/25v1/gis/pluto.gdb.zip": b"g" * 40,
        },
    )
    result = run(templates, "--execute", "-a", "datasets", "-a", "publishing", "-d", "multi", "-d", "db-pluto", "--workers", "4")  # fmt: skip
    assert result.exit_code == 0, result.output

    folder = [k for k in copied if k.startswith("ingest/datasets/multi/1/")]
    assert len(folder) == len(MULTI)
    assert folder[-1] == "ingest/datasets/multi/1/config.json"
    publish = [k for k in copied if k.startswith("pluto/25v1/published/build/")]
    assert len(publish) == 3
    assert publish[-1] == "pluto/25v1/published/build/build_metadata.json"
    assert "Folders completed: 3 of 3." in result.output
    assert "materialize `version_catalog`" in result.output


def test_interrupted_folder_is_redone(stores, templates, record_copies):
    source, dest = stores
    copied, fail = record_copies
    _put(source, "do-recipes", MULTI)
    fail.add("datasets/multi/1/part3.parquet")
    result = run(templates, "--execute", "-a", "datasets", "-d", "multi")
    assert result.exit_code == 1
    assert "ingest/datasets/multi/1/config.json" not in _keys("recipes")
    assert "Folders completed: 0 of 1" in result.output

    fail.clear()
    plan = _full_plan(stores, templates, areas=("datasets",), datasets=("multi",))
    (folder,) = plan.folders
    assert folder.status == "copy" and "resuming" in folder.reason
    assert sorted(i.source.key for i in plan.items if i.status == "copy") == [
        "datasets/multi/1/config.json",
        "datasets/multi/1/part3.parquet",
    ]
    copied.clear()
    assert run(templates, "--execute", "-a", "datasets", "-d", "multi").exit_code == 0
    assert copied == [
        "ingest/datasets/multi/1/part3.parquet",
        "ingest/datasets/multi/1/config.json",
    ]


def test_data_files_without_config_json_are_redone(stores, templates):
    source, dest = stores
    _put(source, "do-recipes", MULTI)
    # Every data file there, from some earlier copy, but no config.json: not complete.
    _put(dest, "recipes", {f"ingest/{k}": v for k, v in MULTI.items() if "part" in k})
    plan = _full_plan(stores, templates, areas=("datasets",), datasets=("multi",))
    assert [i.source.key for i in plan.items if i.status == "copy"] == [
        "datasets/multi/1/config.json"
    ]
    assert plan.folders[0].status == "copy"


class Recorder:
    """A client that records the calls made through it."""

    def __init__(self, client):
        self._client = client
        self.calls: list[tuple[str, str]] = []

    def get_paginator(self, name):
        paginator = self._client.get_paginator(name)
        recorder = self

        class Paginator:
            def paginate(self, **kwargs):
                recorder.calls.append((name, kwargs.get("Prefix", "")))
                return paginator.paginate(**kwargs)

        return Paginator()

    def __getattr__(self, name):
        attr = getattr(self._client, name)
        if not callable(attr):
            return attr

        def call(*args, **kwargs):
            self.calls.append((name, kwargs.get("Key", kwargs.get("Prefix", ""))))
            return attr(*args, **kwargs)

        return call


def _catalog_for(dest, prefix: str = "ingest/datasets/") -> dict:
    """A fake catalog: a row for every version folder with a config.json at the destination."""
    from types import SimpleNamespace

    rows = {}
    for o in migrate._list(dest, "recipes", prefix):
        parts = o["Key"][len(prefix) :].split("/")
        if len(parts) == 3 and parts[2] == "config.json":
            location = f"s3://recipes/{prefix}{parts[0]}/{parts[1]}/"
            rows[location] = SimpleNamespace(location=location, details={}, archived_at=None)  # fmt: skip
    return rows


@pytest.mark.parametrize("mode", ["listing", "catalog", "trusted catalog"])
def test_present_folder_skipped_without_copying(stores, templates, record_copies, mode):
    source, dest = stores
    copied, _ = record_copies
    _put(source, "do-recipes", MULTI)
    assert run(templates, "--execute", "-a", "datasets", "-d", "multi").exit_code == 0
    copied.clear()

    recorder = Recorder(dest)
    plan = migrate.plan(
        source,
        recorder,
        _areas(),
        migrate.Selection(areas=("datasets",), datasets=("multi",)),
        [],
        catalog=None if mode == "listing" else _catalog_for(dest),
        trust_catalog=mode == "trusted catalog",
    )
    assert {i.status for i in plan.items} == {"present"}
    assert plan.folders[0].status == "present"
    lists = [c for c in recorder.calls if c[0] == "list_objects_v2"]
    heads = [c for c in recorder.calls if c[0] == "head_object"]
    if mode == "listing":
        assert len(lists) == 1
    else:
        assert lists == []
    # Never a data file: at most the marker.
    assert heads == ([] if mode == "trusted catalog" else [("head_object", "ingest/datasets/multi/1/config.json")])  # fmt: skip
    assert not [c for c in recorder.calls if c[0] in ("get_object", "upload_fileobj")]

    migrate.execute(source, dest, _areas(), plan.items, workers=2, part_size_mb=16)
    assert copied == []


def _signature(plan):
    return (
        sorted((i.dest_key, i.status) for i in plan.items),
        sorted((f.dest_prefix, f.status, f.reason) for f in plan.folders),
    )  # fmt: skip


def test_catalog_and_listing_plan_the_same(stores, templates):
    source, dest = stores
    _put(source, "do-recipes", MULTI)
    assert run(templates, "--execute", "-a", "datasets", "-a", "private").exit_code == 0
    # A stale catalog: it hasn't seen 20250101 copied, and still has multi/1, which is gone.
    catalog = _catalog_for(dest)
    del catalog["s3://recipes/ingest/datasets/dpr_parks/20250101/"]
    dest.delete_object(Bucket="recipes", Key="ingest/datasets/multi/1/config.json")
    # New at DigitalOcean since, and an interrupted folder.
    _put(source, "do-recipes", {
        "datasets/dpr_parks/20260101/dpr_parks.parquet": b"newest",
        "datasets/dpr_parks/20260101/config.json": _config("20260101", "2099-06-01T00:00:00-05:00"),
    })  # fmt: skip
    # Azure ingested a version DigitalOcean also has.
    _put(source, "do-private", {"datasets/dcp_zoning_private/26d/config.json": b'{"id": "z", "version": "26d"}'})  # fmt: skip
    _put(dest, "recipes", {"inbox/dcp_zoning_private/26d/config.json": b'{"id": "z", "version": "26d", "azure": 1}'})  # fmt: skip

    areas = ("datasets", "private")
    listed = _full_plan(stores, templates, areas=areas)
    cataloged = _full_plan(stores, templates, areas=areas, catalog=catalog)
    assert listed.presence == {"datasets": "listing", "private": "listing"}
    assert cataloged.presence == {"datasets": "catalog", "private": "listing"}
    assert _signature(listed) == _signature(cataloged)
    status = {f.dest_prefix: f.status for f in listed.folders}
    assert status == {
        "ingest/datasets/dpr_parks/20250101/": "present",
        "ingest/datasets/dpr_parks/20260101/": "copy",
        "ingest/datasets/multi/1/": "copy",
        "inbox/dcp_zoning_private/26d/": "conflict",
    }


def test_load_catalog(monkeypatch):
    from types import SimpleNamespace

    from dcpy.services import catalog

    monkeypatch.delenv(catalog.CATALOG_PG_URL_ENV_VAR, raising=False)
    assert migrate.load_catalog("recipes", ["ingest/datasets/"]) is None

    monkeypatch.setenv(catalog.CATALOG_PG_URL_ENV_VAR, "postgresql://nowhere/de_apps")

    def unreachable(*args, **kwargs):
        raise RuntimeError("timeout")

    monkeypatch.setattr(catalog, "query", unreachable)
    assert migrate.load_catalog("recipes", ["ingest/datasets/"]) is None

    rows = [
        SimpleNamespace(location="s3://recipes/ingest/datasets/a/1/"),
        SimpleNamespace(location="s3://recipes/datasets/a/1/"),  # DigitalOcean's
        SimpleNamespace(location=None),
    ]
    monkeypatch.setattr(catalog, "query", lambda *a, **k: rows)
    found = migrate.load_catalog("recipes", ["ingest/datasets/"])
    assert list(found) == ["s3://recipes/ingest/datasets/a/1/"]


def test_version_conflict_reported_and_never_overwritten(stores, templates):
    source, dest = stores
    prefix = "ingest/datasets/dpr_parks/20250101/"
    azure = {f"{prefix}config.json": _config("20250101", "2025-01-02T00:00:00-05:00"), f"{prefix}dpr_parks.parquet": b"azure's own"}  # fmt: skip
    _put(dest, "recipes", azure)
    for flag in ([], ["--overwrite"]):
        result = run(templates, "--execute", "-a", "datasets", "-d", "dpr_parks", *flag)
        assert result.exit_code == 0, result.output
        assert "Version conflicts" in result.output
        assert f"recipes/{prefix}" in result.output
        for key, body in azure.items():
            assert _body(key) == body


def test_inbox_same_size_new_etag_recopied(stores, templates):
    source, dest = stores
    assert run(templates, "--execute", "-a", "inbox").exit_code == 0
    key = "db-zap/20250101/dcp_projects/dcp_projects_internal.csv"
    source.put_object(Bucket="do-private", Key=key, Body=b"zaq")  # same size as b"zap"
    items = {i.source.key: i.status for i in _plan(stores, templates, areas=("inbox",))}
    assert items == {key: "copy", "dob_cofos/2025-06/dob_cofos.csv": "present"}
    assert run(templates, "--execute", "-a", "inbox").exit_code == 0
    assert _body(f"inbox/{migrate.inbox_key_to_azure(key)}") == b"zaq"


def test_inbox_written_at_azure_is_a_conflict(stores, templates):
    source, dest = stores
    key = "inbox/dob_cofos/2025-06/dob_cofos.csv"
    dest.put_object(Bucket="recipes", Key=key, Body=b"azure")  # no source_etag
    items = {i.dest_key: i.status for i in _plan(stores, templates, areas=("inbox",))}
    assert items[key] == "conflict"


def test_unstamped_version_same_size_different_bytes_is_a_conflict(stores, templates):
    source, dest = stores
    key = "ingest/datasets/dpr_parks/20250101/config.json"
    body = b'{"id": "dpr_parks", "version": "20250102"}'  # as long as DigitalOcean's
    assert len(body) == len(SOURCE_OBJECTS["do-recipes"]["datasets/dpr_parks/20250101/config.json"])  # fmt: skip
    dest.put_object(Bucket="recipes", Key=key, Body=body)
    plan = _full_plan(stores, templates, areas=("datasets",), datasets=("dpr_parks",))
    folder = next(f for f in plan.folders if f.dest_prefix.endswith("/20250101/"))
    assert folder.status == "conflict" and folder.complete


# FacDB's AIMS and facility-list templates read the inbox (`type: inbox, key: X`); on
# DigitalOcean the files are still at edm-private/X.
FACDB_INBOX = {
    "hra_facilities": "hra/facilities/HRA_Buildings_AIMS_2025.xlsx",
    "omb_aims_buildings": "omb/aims/buildings_2025.csv",
    "acs_facilities": None,
    "dohmh_facilities": None,
    "dot_facilities": None,
    "dsny_facilities": None,
}


@pytest.mark.parametrize("template_id", sorted(FACDB_INBOX))
def test_facdb_inbox_files_found_at_edm_private(template_id):
    """Each template reads X in the inbox, and the inbox area finds X in edm-private and
    writes it to recipes/inbox/X, which the template then matches."""
    sources = [
        s for s in migrate.inbox_sources(REAL_TEMPLATES) if s.template_id == template_id
    ]
    assert len(sources) == 1
    area = _areas()["inbox"]
    private = migrate.area_sources(area, sources)
    assert [s.template_id for s in private] == [template_id]
    key = FACDB_INBOX[template_id] or private[0].key_template.replace(
        "{{ version }}", "2025"
    )
    assert private[0].matches(key)
    assert migrate.dest_key(area, key) == f"inbox/{key}"
    assert sources[0].matches(key)


def test_dagster_clients_refuse_shared_buckets(endpoints, monkeypatch):
    monkeypatch.setenv("AWS_S3_ENDPOINT", SOURCE_ENDPOINT)
    monkeypatch.setenv("DO_S3_ENDPOINT", SOURCE_ENDPOINT)
    monkeypatch.setenv("DO_S3_ACCESS_KEY_ID", "do")
    monkeypatch.setenv("DO_S3_SECRET_ACCESS_KEY", "do")
    with pytest.raises(migrate.MigrationConfigError, match="share"):
        migrate.dagster_clients(migrate.Buckets(dest_recipes="edm-recipes"))
    # One host, separate buckets: the stack's stand-in.
    migrate.dagster_clients(BUCKETS)


def test_dagster_clients_reach_a_denied_digitalocean(endpoints, monkeypatch):
    monkeypatch.setenv("DO_S3_ENDPOINT", SOURCE_ENDPOINT)
    monkeypatch.setenv("DO_S3_ACCESS_KEY_ID", "do")
    monkeypatch.setenv("DO_S3_SECRET_ACCESS_KEY", "do")
    monkeypatch.setenv("AWS_S3_ENDPOINT", DEST_ENDPOINT)
    monkeypatch.setenv("DCPY_S3_ENDPOINT_DENYLIST", "do.test")
    source, dest = migrate.dagster_clients(migrate.Buckets())
    assert source.meta.endpoint_url == SOURCE_ENDPOINT
    assert dest.meta.endpoint_url == DEST_ENDPOINT


def test_buckets_from_env(monkeypatch):
    monkeypatch.setenv("DO_PUBLISHING_BUCKET", "do-publishing")
    monkeypatch.setenv("RECIPES_BUCKET", "az-recipes")
    monkeypatch.delenv("DO_RECIPES_BUCKET", raising=False)
    monkeypatch.delenv("PUBLISHING_BUCKET", raising=False)
    buckets = migrate.buckets_from_env()
    assert buckets.source_publishing == "do-publishing"
    assert buckets.source_recipes == "edm-recipes"
    assert buckets.dest_recipes == "az-recipes"
    assert buckets.dest_publishing == "products"  # Azure's, never an edm-* name

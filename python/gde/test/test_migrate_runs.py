"""Planning into the migration's manifest and copying from it (dcpy.gde.migrate_runs), against
moto for both ends and an in-memory manifest. The manifest's SQL runs in the stack test
(apps/stack/tests/test_migration.py)."""

import json
from dataclasses import replace

import pytest
from moto import mock_aws

from dcpy import configuration
from dcpy.gde import migrate_do_to_azure as engine
from dcpy.gde import migrate_manifest as manifest
from dcpy.gde import migrate_runs
from dcpy.utils import s3

SOURCE_ENDPOINT = "https://do.test"
DEST_ENDPOINT = "https://az.test"
BUCKETS = engine.Buckets(
    source_recipes="do-recipes",
    source_private="do-private",
    source_publishing="do-publishing",
    dest_recipes="edm-recipes",
    dest_publishing="edm-publishing",
)
REAL_TEMPLATES = configuration.PROJECT_ROOT_PATH / "ingest_templates"


def _config(version: str, year: str) -> str:
    return json.dumps(
        {
            "id": "dpr_parks",
            "version": version,
            "run_details": {"timestamp": f"{year}-01-02T00:00:00"},
        }
    )


def _sdv(*pairs: tuple[str, str]) -> str:
    return "schema_name,v\n" + "".join(f"{d},{v}\n" for d, v in pairs)


SOURCE = {
    "do-publishing": {
        "db-pluto/publish/24v1/build_metadata.json": json.dumps(
            {
                "recipe": {
                    "inputs": {"datasets": [{"id": "dpr_parks", "version": "20240101"}]}
                }
            }
        ),
        "db-pluto/publish/24v1/pluto.zip": "zip",
        "db-pluto/publish/24v2/source_data_versions.csv": _sdv(
            ("dpr_parks", "20250101")
        ),
        "db-pluto/publish/24v2/pluto.zip": "zip2",
        "db-pluto/publish/latest/pluto.zip": "zip2",
        "db-pluto/draft/24v3/1-init/pluto.zip": "draft",
        "db-pluto/build/branch/pluto.zip": "build",
        # a build, never published, used build_only 1
        "db-pluto/build/branch/source_data_versions.csv": _sdv(("build_only", "1")),
    },
    "do-recipes": {
        **{
            f"datasets/dpr_parks/{v}/{name}": body
            for v, year in (
                ("20230101", "2023"),
                ("20240101", "2024"),
                ("20250101", "2025"),
            )
            for name, body in (
                ("config.json", _config(v, year)),
                ("dpr_parks.parquet", v),
            )
        },
        "datasets/dpr_parks/latest/config.json": _config("20250101", "2025"),
        # 0: used by nothing, and not the latest: not copied. 2: the latest.
        **{
            f"datasets/build_only/{v}/config.json": _config(v, year)
            for v, year in (("0", "2023"), ("1", "2024"), ("2", "2025"))
        },
        "raw/dpr_parks/2024-01-01T00:00:00/config.json": _config("20240101", "2024"),
        "raw/dpr_parks/2024-01-01T00:00:00/parks.zip": "raw24",
        "raw/dpr_parks/2023-01-01T00:00:00/config.json": _config("20230101", "2023"),
        "raw/dpr_parks/2023-01-01T00:00:00/parks.zip": "raw23",
    },
    "do-private": {
        # Placed by hand: no config.json, and the console's zero-byte folder placeholders.
        "datasets/private_ds/": "",
        "datasets/private_ds/1/": "",
        "datasets/private_ds/1/outputs.zip": "private zip",
        "datasets/private_ds/1/notes.csv": "a,b",
        # FacDB's HRA template reads edm-recipes inbox/hra/...; on DigitalOcean it's here.
        "hra/facilities/HRA_Buildings_AIMS_2025.xlsx": "hra",
        "hra/facilities/not_read.txt": "stray",
    },
}


class FakeManifest:
    """manifest's upsert, rows and Marker, in memory, with the table's semantics."""

    def __init__(self):
        self.items: dict[tuple[str, str, str], manifest.Row] = {}

    def upsert(self, rows, conn_url=None):
        counts = manifest.UpsertCounts()
        for r in rows:
            k = (r.area, r.source_bucket, r.source_prefix)
            old = self.items.get(k)
            if old is None:
                self.items[k] = replace(r)
                counts.added += 1
            elif old.fingerprint != r.fingerprint and old.status != "pending":
                self.items[k] = replace(
                    r,
                    status="pending",
                    error=f"changed at DigitalOcean since it was {old.status}",
                )
                counts.reopened += 1
            else:
                self.items[k] = replace(r, status=old.status, error=old.error)
                counts.unchanged += 1
        return counts

    def rows(self, *, key=None, products=None, statuses=None, conn_url=None):
        return [
            replace(r)
            for _, r in sorted(self.items.items())
            if (key is None or r.key == key)
            and (products is None or (r.area == "publishing") == products)
            and (statuses is None or r.status in statuses)
        ]

    def status(self, area: str, prefix: str) -> str:
        return next(
            r.status
            for r in self.items.values()
            if (r.area, r.source_prefix) == (area, prefix)
        )

    def statuses(self) -> dict[tuple[str, str], str]:
        return {(r.area, r.source_prefix): r.status for r in self.items.values()}

    def marker(self, conn_url=None):
        fake = self

        class Marker:
            def mark(self, row, status, error=None):
                fake.items[
                    (row.area, row.source_bucket, row.source_prefix)
                ].status = status
                fake.items[
                    (row.area, row.source_bucket, row.source_prefix)
                ].error = error
                row.status, row.error = status, error

            def __enter__(self):
                return self

            def __exit__(self, *exc):
                pass

        return Marker()


@pytest.fixture
def fake(monkeypatch):
    found = FakeManifest()
    monkeypatch.setattr(manifest, "upsert", found.upsert)
    monkeypatch.setattr(manifest, "rows", found.rows)
    monkeypatch.setattr(manifest, "Marker", found.marker)
    return found


@pytest.fixture
def templates(tmp_path):
    folder = tmp_path / "templates"
    folder.mkdir()
    for name in ("hra_facilities", "omb_aims_buildings"):
        (folder / f"{name}.yml").write_text(
            (REAL_TEMPLATES / f"{name}.yml").read_text()
        )
    return folder


@pytest.fixture
def stores(monkeypatch):
    monkeypatch.setenv("AWS_DEFAULT_REGION", "us-east-1")
    monkeypatch.delenv("DCPY_S3_ENDPOINT_DENYLIST", raising=False)
    monkeypatch.delenv("DCPY_CATALOG_PG_URL", raising=False)
    with mock_aws():
        source = s3.client(
            endpoint=SOURCE_ENDPOINT, access_key_id="d", secret_access_key="d"
        )
        dest = s3.client(
            endpoint=DEST_ENDPOINT, access_key_id="a", secret_access_key="a"
        )
        for bucket, objects in SOURCE.items():
            source.create_bucket(Bucket=bucket)
            for key, body in objects.items():
                source.put_object(Bucket=bucket, Key=key, Body=body)
        for bucket in ("edm-recipes", "edm-publishing"):
            dest.create_bucket(Bucket=bucket)
        yield source, dest


def _keys(dest, bucket: str) -> list[str]:
    found = dest.list_objects_v2(Bucket=bucket).get("Contents", [])
    return sorted(o["Key"] for o in found)


def _plan(stores, templates, **kwargs):
    source, _ = stores
    # no recipes, unless a test passes some
    kwargs.setdefault("products_dir", templates.parent / "no_products")
    return migrate_runs.plan(
        source, BUCKETS, recipes_root_folder="ingest", templates_dir=templates,
        products=["db-pluto"], input_prefixes=["db-pluto"], workers=2, **kwargs,
    )  # fmt: skip


def _copy(stores, templates, key, **kwargs):
    source, dest = stores
    return migrate_runs.copy(
        source, dest, key, products=key.startswith("db-"), workers=2,
        recipes_root_folder="ingest", templates_dir=templates, **kwargs,
    )  # fmt: skip


EXPECTED_ROWS = {
    ("publishing", "db-pluto/publish/24v1/"),
    ("publishing", "db-pluto/publish/24v2/"),
    ("datasets", "datasets/dpr_parks/20240101/"),
    ("datasets", "datasets/dpr_parks/20250101/"),
    ("datasets", "datasets/build_only/1/"),
    ("datasets", "datasets/build_only/2/"),
    ("raw", "raw/dpr_parks/2024-01-01T00:00:00/"),
    ("private", "datasets/private_ds/1/"),
    ("inbox", "hra/facilities/HRA_Buildings_AIMS_2025.xlsx"),
}


def test_plan_rows(stores, templates, fake):
    planned = _plan(stores, templates)
    assert {(r.area, r.source_prefix) for r in planned.rows} == EXPECTED_ROWS
    assert planned.counts.added == len(EXPECTED_ROWS)
    assert planned.product_keys == ["db-pluto"]
    assert planned.recipe_keys == [
        "build_only",
        "dpr_parks",
        "hra_facilities",
        "private_ds",
    ]
    by_prefix = {r.source_prefix: r for r in planned.rows}
    published = by_prefix["db-pluto/publish/24v1/"]
    assert (published.version, published.objects, published.dest_prefix) == (
        "24v1", 2, "pluto/24v1/published/build/",
    )  # fmt: skip
    assert by_prefix["raw/dpr_parks/2024-01-01T00:00:00/"].dest_prefix == (
        "ingest/raw/dpr_parks/2024-01-01T00:00:00/"
    )
    hra = by_prefix["hra/facilities/HRA_Buildings_AIMS_2025.xlsx"]
    assert (hra.key, hra.dest_bucket, hra.dest_prefix) == (
        "hra_facilities", "edm-recipes", "inbox/hra/facilities/HRA_Buildings_AIMS_2025.xlsx",
    )  # fmt: skip
    assert set(fake.statuses().values()) == {"pending"}


RAW_SOURCE = "edm.recipes.raw_datasets"


def test_plan_raw_inputs(stores, templates, fake, tmp_path):
    """Raw folders builds read straight from the raw store are planned: one a build record
    names, and one a recipe pins that no build has used yet."""
    source, _ = stores
    raw = {
        f"raw/dcp_cscl_gdb/{ts}/{name}": body
        for ts in ("2026-09-17T14:26:25", "2026-11-06T13:03:25", "2026-01-01T00:00:00")
        for name, body in (("config.json", "{}"), ("ETL Working GDB.gdb.zip", ts))
    }
    for key, body in raw.items():
        source.put_object(Bucket="do-recipes", Key=key, Body=body)
    source.put_object(
        Bucket="do-publishing",
        Key="db-pluto/draft/26d/1-raw/build_metadata.json",
        Body=json.dumps(
            {
                "recipe": {
                    "inputs": {
                        "datasets": [
                            {
                                "id": "dcp_cscl_gdb",
                                "version": "2026-09-17T14:26:25",
                                "source": RAW_SOURCE,
                            }
                        ]
                    }
                }
            }
        ),
    )
    products = tmp_path / "products"
    (products / "cscl").mkdir(parents=True)
    (products / "cscl" / "recipe.yml").write_text(
        f"inputs:\n  dataset_defaults:\n    source: {RAW_SOURCE}\n  datasets:\n"
        "  - name: dcp_cscl_gdb\n    version: '2026-11-06T13:03:25'\n"
        "  - name: dcp_cscl_gdb\n    version: 'not-on-do'\n"
    )
    planned = _plan(stores, templates, products_dir=products)
    assert {(r.area, r.source_prefix) for r in planned.rows} == EXPECTED_ROWS | {
        ("raw", "raw/dcp_cscl_gdb/2026-09-17T14:26:25/"),
        ("raw", "raw/dcp_cscl_gdb/2026-11-06T13:03:25/"),
    }
    by_prefix = {r.source_prefix: r for r in planned.rows}
    pinned = by_prefix["raw/dcp_cscl_gdb/2026-11-06T13:03:25/"]
    assert (pinned.key, pinned.version, pinned.objects, pinned.dest_prefix) == (
        "dcp_cscl_gdb", "2026-11-06T13:03:25", 2,
        "ingest/raw/dcp_cscl_gdb/2026-11-06T13:03:25/",
    )  # fmt: skip
    assert "dcp_cscl_gdb" in planned.recipe_keys
    assert planned.root_set.raw_unresolved == {
        ("dcp_cscl_gdb", "not-on-do"): {"cscl/recipe.yml"}
    }

    _copy(stores, templates, "dcp_cscl_gdb", execute_=True)
    assert _keys(stores[1], "edm-recipes") == sorted(
        f"ingest/{k}" for k in raw if "2026-01-01" not in k
    )


def test_dry_run_copies_nothing(stores, templates, fake):
    _plan(stores, templates)
    result = _copy(stores, templates, "db-pluto")
    assert not result.executed and len(result.rows) == 2
    assert _keys(stores[1], "edm-publishing") == []
    assert set(fake.statuses().values()) == {"pending"}


def test_copy_marks_rows_and_rerun_is_a_no_op(stores, templates, fake):
    _plan(stores, templates)
    for key in ("db-pluto", "build_only", "dpr_parks", "private_ds", "hra_facilities"):
        result = _copy(stores, templates, key, execute_=True)
        assert not result.failures
    assert set(fake.statuses().values()) == {"copied"}
    _, dest = stores
    assert _keys(dest, "edm-publishing") == [
        "pluto/24v1/published/build/build_metadata.json",
        "pluto/24v1/published/build/pluto.zip",
        "pluto/24v2/published/build/pluto.zip",
        "pluto/24v2/published/build/source_data_versions.csv",
    ]
    assert _keys(dest, "edm-recipes") == [
        "inbox/hra/facilities/HRA_Buildings_AIMS_2025.xlsx",
        "inbox/private_ds/1/notes.csv",
        "inbox/private_ds/1/outputs.zip",
        "ingest/datasets/build_only/1/config.json",
        "ingest/datasets/build_only/2/config.json",
        "ingest/datasets/dpr_parks/20240101/config.json",
        "ingest/datasets/dpr_parks/20240101/dpr_parks.parquet",
        "ingest/datasets/dpr_parks/20250101/config.json",
        "ingest/datasets/dpr_parks/20250101/dpr_parks.parquet",
        "ingest/raw/dpr_parks/2024-01-01T00:00:00/config.json",
        "ingest/raw/dpr_parks/2024-01-01T00:00:00/parks.zip",
    ]
    again = _copy(stores, templates, "dpr_parks", execute_=True)
    assert again.rows == [] and again.objects_copied == 0

    # Re-planning keeps statuses; a newly published version adds pending rows, and only those
    # are copied.
    source, _ = stores
    source.put_object(
        Bucket="do-publishing",
        Key="db-pluto/publish/24v3/source_data_versions.csv",
        Body=_sdv(("dpr_parks", "20230101")),
    )
    planned = _plan(stores, templates)
    assert (planned.counts.added, planned.counts.reopened) == (3, 0)
    pending = {k for k, v in fake.statuses().items() if v == "pending"}
    assert pending == {
        ("publishing", "db-pluto/publish/24v3/"),
        ("datasets", "datasets/dpr_parks/20230101/"),
        ("raw", "raw/dpr_parks/2023-01-01T00:00:00/"),
    }
    result = _copy(stores, templates, "dpr_parks", execute_=True)
    assert result.objects_copied == 4
    assert set(fake.statuses().values()) == {"copied", "pending"}


def test_complete_at_destination_marked_copied_without_copying(stores, templates, fake):
    _plan(stores, templates)
    _copy(stores, templates, "dpr_parks", execute_=True)
    for r in fake.items.values():
        r.status = "pending"
    result = _copy(stores, templates, "dpr_parks", execute_=True)
    assert result.objects_copied == 0
    assert {fake.status("datasets", "datasets/dpr_parks/20240101/")} == {"copied"}


def test_failed_copy_marks_failed_and_holds_the_marker(
    stores, templates, fake, monkeypatch
):
    _plan(stores, templates)
    real = engine.copy_one

    def flaky(source, dest, areas, item, config, attempts=3):
        if item.source.key.endswith("20240101/dpr_parks.parquet"):
            raise RuntimeError("boom")
        return real(source, dest, areas, item, config, attempts)

    monkeypatch.setattr(engine, "copy_one", flaky)
    result = _copy(stores, templates, "dpr_parks", execute_=True)
    assert len(result.failures) == 1
    row = fake.items[("datasets", "do-recipes", "datasets/dpr_parks/20240101/")]
    assert row.status == "failed" and "boom" in row.error
    assert "ingest/datasets/dpr_parks/20240101/config.json" not in _keys(
        stores[1], "edm-recipes"
    )
    assert fake.status("datasets", "datasets/dpr_parks/20250101/") == "copied"

    monkeypatch.setattr(engine, "copy_one", real)
    assert not _copy(stores, templates, "dpr_parks", execute_=True).failures
    assert fake.status("datasets", "datasets/dpr_parks/20240101/") == "copied"


def test_conflict_marks_failed(stores, templates, fake):
    _plan(stores, templates)
    _, dest = stores
    dest.put_object(
        Bucket="edm-recipes",
        Key="ingest/datasets/dpr_parks/20240101/config.json",
        Body=_config("20240101", "2026"),
    )
    result = _copy(stores, templates, "dpr_parks", execute_=True)
    row = fake.items[("datasets", "do-recipes", "datasets/dpr_parks/20240101/")]
    assert row.status == "failed" and row.error.startswith("conflict")
    assert len(result.failures) == 1


def test_verify(stores, templates, fake):
    _plan(stores, templates)
    _copy(stores, templates, "db-pluto", execute_=True)
    _copy(stores, templates, "db-pluto", execute_=True, verify=True)
    assert {
        fake.status("publishing", p)
        for p in ("db-pluto/publish/24v1/", "db-pluto/publish/24v2/")
    } == {"verified"}


def test_changed_at_source_reopens(stores, templates, fake):
    _plan(stores, templates)
    _copy(stores, templates, "hra_facilities", execute_=True)
    key = "hra/facilities/HRA_Buildings_AIMS_2025.xlsx"
    assert fake.status("inbox", key) == "copied"
    stores[0].put_object(Bucket="do-private", Key=key, Body="hra, resent")
    planned = _plan(stores, templates)
    assert planned.counts.reopened == 1
    assert fake.status("inbox", key) == "pending"
    _copy(stores, templates, "hra_facilities", execute_=True)
    assert fake.status("inbox", key) == "copied"
    body = stores[1].get_object(Bucket="edm-recipes", Key=f"inbox/{key}")["Body"].read()
    assert body == b"hra, resent"


def test_buckets_of(fake):
    row = manifest.Row(
        "private",
        "x",
        "1",
        "do-private",
        "datasets/x/1/",
        "az-recipes",
        "inbox/x/1/",
        1,
        1,
        "f",
    )
    buckets = migrate_runs.buckets_of([row])
    assert (buckets.source_private, buckets.dest_recipes) == (
        "do-private",
        "az-recipes",
    )


def test_private_folder_complete_by_keys_and_sizes(stores, templates, fake):
    """No config.json, so no marker: a folder is complete when every source key is at the
    destination with its size. A partial copy is finished, not redone."""
    _plan(stores, templates)
    row = fake.items[("private", "do-private", "datasets/private_ds/1/")]
    assert (row.objects, row.dest_prefix) == (2, "inbox/private_ds/1/")
    source, dest = stores
    dest.put_object(
        Bucket="edm-recipes", Key="inbox/private_ds/1/notes.csv", Body="a,b"
    )
    result = _copy(stores, templates, "private_ds", execute_=True)
    assert result.objects_copied == 1
    assert fake.status("private", "datasets/private_ds/1/") == "copied"
    head = dest.head_object(Bucket="edm-recipes", Key="inbox/private_ds/1/outputs.zip")
    source_etag = source.head_object(
        Bucket="do-private", Key="datasets/private_ds/1/outputs.zip"
    )["ETag"].strip('"')
    assert head["Metadata"][engine.SOURCE_ETAG] == source_etag

    # A file of another size at the destination is a conflict, never overwritten.
    fake.items[("private", "do-private", "datasets/private_ds/1/")].status = "pending"
    dest.put_object(
        Bucket="edm-recipes", Key="inbox/private_ds/1/notes.csv", Body="different"
    )
    _copy(stores, templates, "private_ds", execute_=True)
    assert fake.status("private", "datasets/private_ds/1/") == "failed"


@pytest.mark.parametrize(
    "bucket, key",
    [
        ("do-recipes", "inbox/private_ds/2026/file.csv"),  # an inbox folder
        (
            "do-private",
            "private_ds/file.csv",
        ),  # an edm-private folder the inbox area copies
    ],
)
def test_private_id_colliding_with_an_inbox_folder_fails(
    stores, templates, fake, bucket, key
):
    stores[0].put_object(Bucket=bucket, Key=key, Body="x")
    with pytest.raises(engine.MigrationConfigError, match="private_ds"):
        _plan(stores, templates)
    assert fake.items == {}

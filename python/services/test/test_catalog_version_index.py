"""Planning with the version catalog resolves inputs the same as planning from the bucket.

The catalog's rows come from a real sweep of the (moto) bucket; only the database is faked.
"""

import json
from datetime import datetime
from unittest import mock

import pytest

from dcpy.connectors import ingest_datastore
from dcpy.connectors.hybrid_pathed_storage import PathedStorageConnector, StorageType
from dcpy.lifecycle import connector_registry
from dcpy.lifecycle.builds import plan
from dcpy.lifecycle.builds.version_index import InputRequest
from dcpy.services import catalog
from dcpy.services.catalog import db, ingest_versions, version_index
from dcpy.services.catalog.version_index import CatalogVersionIndex
from dcpy.utils import s3

from .conftest import PUBLISHING_BUCKET, RECIPES_BUCKET

STORE = "edm.recipes.datasets"
# Another ingest datastore under another name, bucket and root folder (as DigitalOcean's
# read-only recipes sit beside Azure's during the migration).
OTHER_STORE = "other.recipes.datasets"
OTHER_BUCKET = PUBLISHING_BUCKET
OTHER_ROOT = "ingest/datasets"

RECIPE = """
name: Tester
version: 23v1
product: db-test
env:
  VERSION_PREV: 22v1
inputs:
  missing_versions_strategy: find_freshest
  datasets:
  - name: ingested
  - name: ingested
    version: "20261001"
    import_as: ingested_v1
  - name: library_era
    version: "2020"
  - name: not_in_catalog
  - name: ingested_csv
    file_type: csv
"""


def _put(
    key: str,
    body: bytes | dict = b"",
    metadata: dict | None = None,
    *,
    bucket: str = RECIPES_BUCKET,
    root: str = "datasets",
):
    s3.client().put_object(
        Bucket=bucket,
        Key=f"{root}/{key}",
        Body=json.dumps(body).encode() if isinstance(body, dict) else body,
        Metadata=metadata or {},
    )


def _ingest_config(key, version, ts):
    return {
        "id": key,
        "version": version,
        "attributes": {"name": f"{key} name", "url": f"https://example.com/{key}"},
        "transformation": {"run_details": {"timestamp": ts}},
    }


def _archive(key, version, ts, *, latest=False, extra_files=(), **where):
    config = _ingest_config(key, version, ts)
    for folder in [version, "latest"] if latest else [version]:
        _put(f"{key}/{folder}/{key}.parquet", **where)
        for f in extra_files:
            _put(f"{key}/{folder}/{f}", **where)
        _put(f"{key}/{folder}/config.json", config, **where)


def _seed(**where):
    # late in the evening, New York time: the next day in UTC
    _archive("ingested", "20261001", "2026-10-01T23:30:00-04:00", **where)
    _archive("ingested", "20261101", "2026-11-01T23:30:00-04:00", latest=True, **where)
    # an older version re-archived last: latest, not freshest
    _archive("ingested", "20260901", "2026-11-05T23:30:00-05:00", **where)
    _archive(
        "ingested_csv",
        "20261102",
        "2026-11-02T10:00:00-05:00",
        latest=True,
        extra_files=["ingested_csv.csv"],
        **where,
    )
    _archive(
        "not_in_catalog", "20261103", "2026-11-03T10:00:00-05:00", latest=True, **where
    )
    # library-era: a pg_dump and a csv, no name or url in its config
    for folder in ["2020", "latest"]:
        _put(f"library_era/{folder}/library_era.sql", **where)
        _put(f"library_era/{folder}/library_era.csv", **where)
        _put(
            f"library_era/{folder}/config.json",
            {
                "dataset": {"name": "library_era", "version": "2020"},
                "execution_details": {"timestamp": "2020-01-02T03:04:05-05:00"},
            },
            **where,
        )


def _register(store: str, bucket: str, root: str):
    connector_registry.connectors.register(
        ingest_datastore.Connector(
            conn_type=store,
            storage=PathedStorageConnector.from_storage_kwargs(
                conn_type=store,
                storage_backend=StorageType.S3,
                s3_bucket=bucket,
                root_folder=root,
                _validate_root_path=False,
            ),
        ),
        conn_type=store,
    )


@pytest.fixture
def archives(create_buckets, monkeypatch):
    # datasets/ at the bucket root, as the connector below
    monkeypatch.setenv("RECIPES_BUCKET_ROOT_FOLDER", "")
    _seed()
    _register(STORE, RECIPES_BUCKET, "datasets")
    yield
    connector_registry.reload()


@pytest.fixture
def other_archives(create_buckets, monkeypatch):
    """The same archives only in OTHER_STORE: under a root folder, in another bucket than
    RECIPES_BUCKET, with RECIPES_BUCKET_ROOT_FOLDER saying something else again."""
    monkeypatch.setenv("RECIPES_BUCKET_ROOT_FOLDER", "")
    _seed(bucket=OTHER_BUCKET, root=OTHER_ROOT)
    _register(OTHER_STORE, OTHER_BUCKET, OTHER_ROOT)
    yield
    connector_registry.reload()


@pytest.fixture
def recipe_path(tmp_path):
    path = tmp_path / "recipe.yml"
    path.write_text(RECIPE)
    return path


def _catalog_rows(store=STORE):
    datastore = connector_registry.connectors[store]
    rows, stats = ingest_versions.sweep(datastore, store)
    assert not stats.errors
    return [r for r in rows if r.key != "not_in_catalog"]


def _lock(recipe_path, tmp_path, name, index=None):
    # A fixed build name: the default is made from the current minute.
    planned = plan.plan_recipe(
        recipe_path, version_index=index, build_name="20261209T0000-23v1"
    )
    return plan.generate_lock_file(recipe_path, planned, tmp_path / name).read_text()


@pytest.mark.usefixtures("archives")
def test_catalog_plan_matches_bucket_plan(recipe_path, tmp_path, monkeypatch):
    monkeypatch.delenv(catalog.CATALOG_PG_URL_ENV_VAR, raising=False)
    from_bucket = _lock(recipe_path, tmp_path, "bucket.lock.yml")

    rows = _catalog_rows()
    queries = []

    def query(domain, *, store=None, keys=None, **kwargs):
        queries.append((domain, store, sorted(keys)))
        return rows

    monkeypatch.setenv(catalog.CATALOG_PG_URL_ENV_VAR, "postgresql://catalog")
    monkeypatch.setattr(db, "query", query)
    archive = ingest_datastore.Connector
    with (
        mock.patch.object(
            archive, "get_file_types", autospec=True, side_effect=archive.get_file_types
        ) as ft,
        mock.patch.object(
            archive,
            "get_archive_date",
            autospec=True,
            side_effect=archive.get_archive_date,
        ) as ad,
    ):
        from_catalog = _lock(
            recipe_path, tmp_path, "catalog.lock.yml", CatalogVersionIndex()
        )

    assert from_catalog == from_bucket
    # one query for every input
    assert queries == [
        ("ingest", STORE, ["ingested", "ingested_csv", "library_era", "not_in_catalog"])
    ]
    # only the dataset the catalog doesn't have went to the bucket
    assert {c.args[1] for c in ft.call_args_list} == {"not_in_catalog"}
    assert {c.args[1] for c in ad.call_args_list} == {"not_in_catalog"}

    # what the lock says, to be sure the comparison means something
    planned = plan.recipe_from_yaml(tmp_path / "catalog.lock.yml")
    by_name = {(d.id, d.import_as): d for d in planned.inputs.datasets}
    freshest = by_name[("ingested", None)]
    assert (freshest.version, freshest.file_type, str(freshest.archive_date)) == (
        "20261101",
        "parquet",
        "2026-11-01",
    )
    assert freshest.name == "ingested name"
    assert by_name[("library_era", None)].file_type == "pg_dump"
    assert by_name[("ingested_csv", None)].file_type == "csv"


@pytest.mark.usefixtures("archives")
def test_catalog_error_falls_back_to_bucket(recipe_path, tmp_path, monkeypatch):
    monkeypatch.delenv(catalog.CATALOG_PG_URL_ENV_VAR, raising=False)
    from_bucket = _lock(recipe_path, tmp_path, "bucket.lock.yml")

    def down(*args, **kwargs):
        raise OSError("connection refused")

    monkeypatch.setenv(catalog.CATALOG_PG_URL_ENV_VAR, "postgresql://catalog")
    monkeypatch.setattr(db, "query", down)
    index = CatalogVersionIndex()
    assert _lock(recipe_path, tmp_path, "catalog.lock.yml", index) == from_bucket


@pytest.mark.usefixtures("archives")
def test_catalog_off_reads_nothing(monkeypatch):
    monkeypatch.delenv(catalog.CATALOG_PG_URL_ENV_VAR, raising=False)
    monkeypatch.setattr(db, "query", mock.Mock(side_effect=AssertionError))
    inputs = [InputRequest("ingested", "freshest")]
    assert CatalogVersionIndex().resolve(STORE, inputs, []) == [None]


@pytest.mark.usefixtures("archives")
def test_rows_for_another_root_folder_are_ignored():
    """A catalog swept while the store's connector read another root folder doesn't answer."""
    rows = _catalog_rows()
    _register(STORE, RECIPES_BUCKET, "ingest/datasets")
    inputs = [
        InputRequest("ingested", "freshest"),
        InputRequest("ingested", "20261101"),
    ]
    assert CatalogVersionIndex.from_rows(
        STORE, rows, inputs, plan.RECIPE_FILE_TYPE_PREFERENCE
    ) == [None, None]


@pytest.mark.usefixtures("archives")
def test_unregistered_or_non_ingest_store_doesnt_answer():
    rows = _catalog_rows()
    inputs = [InputRequest("ingested", "20261101")]
    prefs = plan.RECIPE_FILE_TYPE_PREFERENCE
    assert CatalogVersionIndex.from_rows(STORE, rows, inputs, prefs)[0] is not None
    assert CatalogVersionIndex.from_rows("nope", rows, inputs, prefs) == [None]
    connector_registry.connectors.register(mock.Mock(), conn_type="not.ingest")
    assert CatalogVersionIndex.from_rows("not.ingest", rows, inputs, prefs) == [None]


OTHER_RECIPE = RECIPE.replace(
    "  missing_versions_strategy: find_freshest\n",
    f"  missing_versions_strategy: find_freshest\n  dataset_defaults:\n    source: {OTHER_STORE}\n",
)


@pytest.mark.usefixtures("other_archives")
def test_catalog_answers_for_another_store_under_a_root_folder(tmp_path, monkeypatch):
    """Inputs from a store other than edm.recipes.datasets, under a root folder, are answered
    by the catalog's rows for that store, and plan the same as from the bucket."""
    recipe_path = tmp_path / "recipe.yml"
    recipe_path.write_text(OTHER_RECIPE)
    monkeypatch.delenv(catalog.CATALOG_PG_URL_ENV_VAR, raising=False)
    from_bucket = _lock(recipe_path, tmp_path, "bucket.lock.yml")
    assert f"source: {OTHER_STORE}" in from_bucket

    rows = _catalog_rows(OTHER_STORE)
    assert rows[0].location.startswith(f"s3://{OTHER_BUCKET}/{OTHER_ROOT}/")
    queries = []

    def query(domain, *, store=None, keys=None, **kwargs):
        queries.append((domain, store, sorted(keys)))
        return [r for r in rows if r.store == store]

    monkeypatch.setenv(catalog.CATALOG_PG_URL_ENV_VAR, "postgresql://catalog")
    monkeypatch.setattr(db, "query", query)
    archive = ingest_datastore.Connector
    with mock.patch.object(
        archive, "get_file_types", autospec=True, side_effect=archive.get_file_types
    ) as ft:
        from_catalog = _lock(
            recipe_path, tmp_path, "catalog.lock.yml", CatalogVersionIndex()
        )

    assert from_catalog == from_bucket
    assert queries == [
        (
            "ingest",
            OTHER_STORE,
            ["ingested", "ingested_csv", "library_era", "not_in_catalog"],
        )
    ]
    assert {c.args[1] for c in ft.call_args_list} == {"not_in_catalog"}


@pytest.mark.usefixtures("archives", "other_archives")
def test_each_store_falls_back_on_its_own(tmp_path, monkeypatch):
    """Inputs from two stores: one query per store, and a store whose query fails (or that
    has no rows) is read from the bucket while the other is still answered."""
    recipe_path = tmp_path / "recipe.yml"
    recipe_path.write_text(
        RECIPE
        + f"  - name: ingested\n    import_as: other\n    source: {OTHER_STORE}\n"
    )
    monkeypatch.delenv(catalog.CATALOG_PG_URL_ENV_VAR, raising=False)
    from_bucket = _lock(recipe_path, tmp_path, "bucket.lock.yml")

    rows = {STORE: _catalog_rows(), OTHER_STORE: _catalog_rows(OTHER_STORE)}
    queried = []

    def query(domain, *, store=None, keys=None, **kwargs):
        queried.append(store)
        if store == OTHER_STORE:
            raise OSError("connection refused")
        return rows[store]

    monkeypatch.setenv(catalog.CATALOG_PG_URL_ENV_VAR, "postgresql://catalog")
    monkeypatch.setattr(db, "query", query)
    archive = ingest_datastore.Connector
    with mock.patch.object(
        archive, "get_file_types", autospec=True, side_effect=archive.get_file_types
    ) as ft:
        index = CatalogVersionIndex()
        assert _lock(recipe_path, tmp_path, "catalog.lock.yml", index) == from_bucket
    assert sorted(queried) == sorted([STORE, OTHER_STORE])
    assert {(c.args[0].conn_type, c.args[1]) for c in ft.call_args_list} == {
        (STORE, "not_in_catalog"),
        (OTHER_STORE, "ingested"),
    }


def test_stores_to_refresh(monkeypatch):
    monkeypatch.delenv(ingest_versions.STORES_ENV_VAR, raising=False)
    assert ingest_versions.stores(["a"]) == ["a"]
    monkeypatch.setenv(ingest_versions.STORES_ENV_VAR, " b , c,")
    assert ingest_versions.stores(["a"]) == ["b", "c"]


@pytest.fixture
def registered(create_buckets):
    _register(STORE, RECIPES_BUCKET, "datasets")
    yield
    connector_registry.reload()


def _row(key, version, archived_at, **kwargs):
    return db.VersionRow(
        domain=ingest_versions.DOMAIN,
        store=STORE,
        key=key,
        version=version,
        location=f"s3://{RECIPES_BUCKET}/datasets/{key}/{version}/",
        file_types=["parquet"],
        archived_at=datetime.fromisoformat(archived_at) if archived_at else None,
        details={ingest_versions.ARCHIVED_AT_ISO: archived_at},
        **kwargs,
    )


@pytest.mark.usefixtures("registered")
def test_freshest_skips_versions_in_another_scheme_than_the_newest_archive():
    """dcp_facilities moved from dates to 23v2: the catalog's archive times say so, whatever
    is_latest says."""
    rows = [
        _row("dcp_facilities", "20230430", "2023-04-30T00:00:00+00:00", is_latest=True),
        _row("dcp_facilities", "26v1", "2026-01-01T00:00:00+00:00"),
        _row("dcp_facilities", "23v2", "2023-06-01T00:00:00+00:00"),
        _row("dcp_facilities", "test", "2026-02-01T00:00:00+00:00"),
    ]
    resolved = CatalogVersionIndex.from_rows(
        STORE,
        rows,
        [InputRequest("dcp_facilities", "freshest")],
        plan.RECIPE_FILE_TYPE_PREFERENCE,
    )
    assert resolved[0] is not None and resolved[0].version == "26v1"


@pytest.mark.usefixtures("registered")
def test_archived_versions_for_version_health(monkeypatch):
    monkeypatch.setattr(db, "is_configured", lambda: True)
    rows = [_row("ds", "20240101", "2024-01-01T00:00:00+00:00")]
    elsewhere = _row("ds", "20250101", None)
    elsewhere.location = "s3://another-bucket/ds/20250101/"
    monkeypatch.setattr(db, "query", lambda *a, **k: [*rows, elsewhere])
    listed = version_index.archived_versions(STORE)
    assert listed == {"ds": {"20240101": rows[0].archived_at}}

    monkeypatch.setattr(db, "query", mock.Mock(side_effect=OSError("down")))
    assert version_index.archived_versions(STORE) is None
    monkeypatch.setattr(db, "is_configured", lambda: False)
    assert version_index.archived_versions(STORE) is None


@pytest.mark.usefixtures("registered")
def test_archived_since_for_the_mirror(monkeypatch):
    monkeypatch.setattr(db, "is_configured", lambda: True)
    first = datetime.fromisoformat("2026-12-01T00:00:00+00:00")
    second = datetime.fromisoformat("2026-12-02T00:00:00+00:00")
    rows = [
        _row("ds", "20240101", "2024-01-01T00:00:00+00:00", first_seen_at=second),
        _row("ds", "20250101", None, first_seen_at=first),
    ]
    elsewhere = _row("other", "1", None, first_seen_at=first)
    elsewhere.location = "s3://another-bucket/other/1/"
    query = mock.Mock(return_value=[*rows, elsewhere])
    monkeypatch.setattr(db, "query", query)

    archived, newest = version_index.archived_since(STORE, ["ds", "other"], first)
    assert archived == {"ds": {"20240101": rows[0].archived_at, "20250101": None}}
    assert newest == second
    assert query.call_args.kwargs == {
        "store": STORE,
        "keys": ["ds", "other"],
        "first_seen_after": first,
    }

    monkeypatch.setattr(db, "query", mock.Mock(side_effect=OSError("down")))
    assert version_index.archived_since(STORE, ["ds"], None) is None
    monkeypatch.setattr(db, "is_configured", lambda: False)
    assert version_index.archived_since(STORE, ["ds"], None) is None

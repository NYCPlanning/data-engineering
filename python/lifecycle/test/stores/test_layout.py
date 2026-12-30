import json
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

from dcpy import configuration
from dcpy.connectors.hybrid_pathed_storage import (
    ObjectExistsError,
    PathedStorageConnector,
    StorageType,
)
from dcpy.lifecycle import products
from dcpy.lifecycle.builds import connector as build_connector
from dcpy.lifecycle.builds.artifacts import builds, drafts, published
from dcpy.lifecycle.stores import connectors, publishing
from dcpy.lifecycle.stores.models import (
    DIGITALOCEAN_PRODUCT_PREFIXES,
    LAYOUT,
    BuildKey,
    DraftKey,
    PlanKey,
    PrivateKey,
    PublishKey,
    bucket_for,
    make_build_id,
    migrate_digitalocean_key,
    parse_build_id,
)
from dcpy.utils import s3

from ..conftest import PUBLISHING_BUCKET

BUILD_ID = "20261205T1432-26v1"
BUILDS_BUCKET = "test-builds"


@pytest.fixture
def own_builds_bucket(monkeypatch):
    """BUILDS_BUCKET set: builds and plans at the root of a bucket of their own (Azure)."""
    monkeypatch.setattr(configuration, "BUILDS_BUCKET", BUILDS_BUCKET)


@pytest.mark.parametrize(
    "key, expected",
    [
        (PublishKey("pluto", "25v1"), "pluto/25v1/published"),
        (PublishKey("pluto", "latest"), "pluto/latest/published"),
        (DraftKey("pluto", "25v1", "2-fix"), "pluto/25v1/draft/2-fix"),
        (BuildKey("pluto", BUILD_ID), f"builds/pluto/{BUILD_ID}/build"),
        (
            BuildKey("pluto", "20261205T1432", version="26v1", stage="package"),
            f"builds/pluto/{BUILD_ID}/package",
        ),
        (
            BuildKey.from_build_id("pluto", BUILD_ID, "qa"),
            f"builds/pluto/{BUILD_ID}/qa",
        ),
        (PlanKey("pluto", BUILD_ID), f"builds/pluto/{BUILD_ID}/plan"),
        (
            BuildKey.from_build_id("pluto", BUILD_ID, None),
            f"builds/pluto/{BUILD_ID}",
        ),
        (PrivateKey("dob_jobs", "20250101"), "dob_jobs/20250101"),
    ],
)
def test_paths(key, expected):
    assert key.path == expected
    assert LAYOUT.path(key) == expected


def test_builds_share_the_publishing_bucket_by_default():
    assert configuration.BUILDS_BUCKET is None
    assert LAYOUT.builds_folder == "builds"
    assert bucket_for(BuildKey("pluto", BUILD_ID)) == PUBLISHING_BUCKET
    assert bucket_for(PlanKey("pluto", BUILD_ID)) == PUBLISHING_BUCKET
    assert bucket_for(DraftKey("pluto", "26v1", "1-a")) == PUBLISHING_BUCKET


@pytest.mark.usefixtures("own_builds_bucket")
@pytest.mark.parametrize(
    "key, bucket, path",
    [
        (BuildKey("pluto", BUILD_ID), BUILDS_BUCKET, f"pluto/{BUILD_ID}/build"),
        (
            BuildKey.from_build_id("pluto", BUILD_ID, None),
            BUILDS_BUCKET,
            f"pluto/{BUILD_ID}",
        ),
        (PlanKey("pluto", BUILD_ID), BUILDS_BUCKET, f"pluto/{BUILD_ID}/plan"),
        (DraftKey("pluto", "26v1", "1-a"), PUBLISHING_BUCKET, "pluto/26v1/draft/1-a"),
        (PublishKey("pluto", "26v1"), PUBLISHING_BUCKET, "pluto/26v1/published"),
    ],
)
def test_builds_in_a_bucket_of_their_own(key, bucket, path):
    assert LAYOUT.builds_folder == ""
    assert LAYOUT.builds_root("pluto") == "pluto"
    assert bucket_for(key) == bucket
    assert key.path == path


def test_a_builds_bucket_named_like_the_publishing_bucket_is_shared(monkeypatch):
    monkeypatch.setattr(configuration, "BUILDS_BUCKET", PUBLISHING_BUCKET)
    assert BuildKey("pluto", BUILD_ID).path == f"builds/pluto/{BUILD_ID}/build"
    assert bucket_for(BuildKey("pluto", BUILD_ID)) == PUBLISHING_BUCKET


def test_private_keys_have_no_publishing_bucket():
    with pytest.raises(TypeError):
        bucket_for(PrivateKey("dob_jobs", "20250101"))


@pytest.mark.parametrize(
    "key",
    [
        BuildKey("pluto", "my-branch"),
        BuildKey("pluto", "my-branch", version="26v1"),
        PlanKey("pluto", "26v1:main:20260622T1325"),
    ],
)
def test_build_ids_are_strict(key):
    with pytest.raises(ValueError, match="timestamp"):
        key.path


def test_files_path():
    draft = DraftKey("pluto", "26v1", "1-first")
    assert LAYOUT.files_path(draft) == "pluto/26v1/draft/1-first/build"
    assert LAYOUT.files_path(draft, "qa") == "pluto/26v1/draft/1-first/qa"
    assert (
        LAYOUT.files_path(PublishKey("pluto", "26v1")) == "pluto/26v1/published/build"
    )
    build = BuildKey.from_build_id("pluto", BUILD_ID, "package")
    assert LAYOUT.files_path(build) == build.path


def test_build_ids():
    assert parse_build_id(BUILD_ID) == ("20261205T1432", "26v1")
    assert parse_build_id("20261205T1432-2026-01-01") == ("20261205T1432", "2026-01-01")
    assert make_build_id("26v1", "20261205T1432") == BUILD_ID
    assert parse_build_id(make_build_id("26v1"))[1] == "26v1"
    assert BuildKey.from_build_id("p", BUILD_ID) == BuildKey(
        "p", "20261205T1432", "26v1"
    )
    with pytest.raises(ValueError):
        BuildKey.from_build_id("p", "my-branch")
    with pytest.raises(ValueError):
        parse_build_id("26v1-20261205T1432")


@pytest.mark.parametrize(
    "old, new",
    [
        ("pluto/publish/25v1/x", "pluto/25v1/published/build/x"),
        ("pluto/publish/25v1/a/b.csv", "pluto/25v1/published/build/a/b.csv"),
        ("pluto/publish/latest/x", None),
        ("pluto/draft/latest/1/x", None),
        ("pluto/draft/25v1/2/x", "pluto/25v1/draft/2/build/x"),
        ("pluto/draft/25v1/2-fix/a/b.zip", "pluto/25v1/draft/2-fix/build/a/b.zip"),
        ("pluto/build/my-branch/x", None),
        ("pluto/plan/25v1/recipe.lock.yml", None),
        ("db-pluto/publish/25v1/x", "pluto/25v1/published/build/x"),
        ("db-eddt/draft/26v1/1/x", "edde/26v1/draft/1/build/x"),
        ("db-kpdb/publish/2026-10-01/x", "knownprojects/2026-10-01/published/build/x"),
        ("db-green-fast-track/publish/v1/x", "green_fast_track/v1/published/build/x"),
        ("db-factfinder-qa/publish/v1/x", "factfinder/v1/published/build/x"),
        ("db-ceqr/publish/2024/x", "ceqr/2024/published/build/x"),
    ],
)
def test_migrate_digitalocean_key(old, new):
    assert migrate_digitalocean_key(old) == new


@pytest.mark.parametrize(
    "bad", ["pluto/publish", "pluto/other/x", "x", "pluto/draft/25v1"]
)
def test_migrate_rejects_other_keys(bad):
    with pytest.raises(ValueError):
        migrate_digitalocean_key(bad)


# Connectors, against local storage


def _local(tmp_path: Path, conn_type: str) -> PathedStorageConnector:
    return PathedStorageConnector.from_storage_kwargs(
        conn_type=conn_type, storage_backend=StorageType.LOCAL, local_dir=tmp_path
    )


def _stores(tmp_path: Path):
    return (
        connectors.create_builds_connector(_local(tmp_path, "b")),
        connectors.create_drafts_connector(_local(tmp_path, "d")),
        connectors.create_published_connector(_local(tmp_path, "p")),
        connectors.create_plan_connector(_local(tmp_path, "pl")),
    )


def _files(root: Path) -> set[str]:
    return {str(p.relative_to(root)) for p in root.rglob("*") if p.is_file()}


def _dir(tmp_path: Path, name: str, files: dict[str, str]) -> Path:
    d = tmp_path / name
    for file, content in files.items():
        (d / file).parent.mkdir(parents=True, exist_ok=True)
        (d / file).write_text(content)
    return d


def test_connectors(tmp_path):
    store = tmp_path / "store"
    store.mkdir()
    builds_conn, drafts_conn, published_conn, plan_conn = _stores(store)
    src = _dir(tmp_path, "src", {"a.csv": "a"})
    lock = _dir(tmp_path, "lock", {"recipe.lock.yml": "x"}) / "recipe.lock.yml"

    plan_conn.push_versioned(
        "pluto", BUILD_ID, source_path=lock, target_path="recipe.lock.yml"
    )
    builds_conn.push_versioned("pluto", BUILD_ID, build_path=src, connector_args={})
    builds_conn.push_versioned(
        "pluto", BUILD_ID, build_path=src, connector_args={}, stage="package"
    )
    drafts_conn.push_versioned("pluto", "26v1.1-first", source_path=src)
    published_conn.push_versioned("pluto", "25v1", source_path=src)

    assert _files(store) == {
        f"builds/pluto/{BUILD_ID}/plan/recipe.lock.yml",
        f"builds/pluto/{BUILD_ID}/build/a.csv",
        f"builds/pluto/{BUILD_ID}/package/a.csv",
        "pluto/26v1/draft/1-first/a.csv",
        "pluto/25v1/published/a.csv",
    }
    assert builds_conn.list_versions("pluto") == [BUILD_ID]
    assert plan_conn.list_versions("pluto") == [BUILD_ID]
    assert drafts_conn.list_versions("pluto") == ["26v1.1-first"]
    assert published_conn.list_versions("pluto") == ["25v1"]
    assert builds_conn.resource_exists("pluto", BUILD_ID, "a.csv", stage="package")
    assert not builds_conn.resource_exists("pluto", BUILD_ID, "", stage="qa")
    assert (
        builds_conn.version_path("pluto", BUILD_ID) == f"builds/pluto/{BUILD_ID}/build"
    )


def _promote(tmp_path, build_files: dict[str, dict[str, str]]) -> set[str]:
    store = tmp_path / "store"
    store.mkdir()
    builds_conn, drafts_conn, _, _ = _stores(store)
    for stage, files in build_files.items():
        src = _dir(tmp_path, f"src_{stage}", files)
        builds_conn.push_versioned(
            "pluto", BUILD_ID, build_path=src, connector_args={}, stage=stage
        )
    # BuildMetadata needs a whole recipe; promotion only needs its version.
    metadata = MagicMock(version="26v1")
    metadata.model_dump.return_value = {"version": "26v1"}
    with (
        patch.object(builds, "get_build_metadata", return_value=metadata),
        patch.object(builds, "get_builds_default_connector", return_value=builds_conn),
        patch.object(builds, "get_drafts_default_connector", return_value=drafts_conn),
        patch.object(
            builds.drafts, "get_drafts_default_connector", return_value=drafts_conn
        ),
    ):
        builds.promote_to_draft("pluto", BUILD_ID, draft_revision_summary="first")
    return {f for f in _files(store) if not f.startswith("builds/")}


def test_promote_copies_the_whole_build(tmp_path):
    files = _promote(
        tmp_path,
        {
            "build": {"pluto.zip": "z", "build_metadata.json": "{}"},
            "package": {"pluto.zip": "z"},
            "qa": {"report.csv": "r"},
        },
    )
    draft = "pluto/26v1/draft/1-first"
    assert files == {
        f"{draft}/build/pluto.zip",
        f"{draft}/build/build_metadata.json",
        f"{draft}/package/pluto.zip",
        f"{draft}/qa/report.csv",
    }


def test_draft_reads_come_from_its_build_folder(tmp_path):
    store = tmp_path / "store"
    store.mkdir()
    _, drafts_conn, _, _ = _stores(store)
    src = _dir(tmp_path, "src", {"build/a.csv": "built", "qa/a.csv": "checked"})
    drafts_conn.push_versioned("pluto", "26v1.1-first", source_path=src)

    out = drafts_conn.pull_versioned(
        "pluto", "26v1.1-first", tmp_path / "out.csv", filepath="a.csv"
    )["path"]
    assert Path(out).read_text() == "built"
    out = drafts_conn.pull_versioned(
        "pluto", "26v1.1-first", tmp_path / "qa.csv", filepath="a.csv", stage="qa"
    )["path"]
    assert Path(out).read_text() == "checked"
    assert drafts_conn.resource_exists("pluto", "26v1.1-first", "a.csv")
    assert not drafts_conn.resource_exists("pluto", "26v1.1-first", "qa/a.csv")


def test_legacy_publishing_lists_the_layout():
    folders = {
        "p/": ["25v1", "26v1"],
        "p/25v1/draft/": ["1-a", "2-b"],
        "builds/p/": [BUILD_ID],
    }
    existing = {"p", "p/25v1/published", "p/25v1/draft", "builds/p"}
    with (
        patch.object(
            publishing.s3, "get_subfolders", side_effect=lambda _, f: folders[f]
        ),
        patch.object(
            publishing, "_prefix_exists", side_effect=lambda _, k: k in existing
        ),
    ):
        assert publishing.get_published_versions("p") == ["25v1"]
        assert publishing.get_draft_versions("p") == ["25v1"]
        assert publishing.get_draft_version_revisions("p", "25v1") == ["2-b", "1-a"]
        assert publishing.get_builds("p") == [BUILD_ID]


def test_digitalocean_prefixes_map_to_products():
    """Every old prefix maps to a product's publishing name."""
    for prefix, product in DIGITALOCEAN_PRODUCT_PREFIXES.items():
        assert prefix.startswith("db-")
        assert products.publishing_name(product) == product


# Immutability: only builds/ changes


def test_publishing_stores_refuse_existing_versions(tmp_path):
    store = tmp_path / "store"
    store.mkdir()
    _, drafts_conn, published_conn, _ = _stores(store)
    src = _dir(tmp_path, "src", {"build/a.csv": "a"})
    drafts_conn.push_versioned("pluto", "26v1.1-first", source_path=src)
    published_conn.push_versioned("pluto", "26v1", source_path=src)

    other = _dir(tmp_path, "other", {"build/a.csv": "b"})
    with pytest.raises(ObjectExistsError, match="pluto/26v1/draft/1-first"):
        drafts_conn.push_versioned("pluto", "26v1.1-first", source_path=other)
    # a single file into an existing version, and a caller's overwrite=True, too
    with pytest.raises(ObjectExistsError, match="pluto/26v1/published/build/a.csv"):
        published_conn.push_versioned(
            "pluto",
            "26v1",
            source_path=other / "build/a.csv",
            target_path="build/a.csv",
            overwrite=True,
        )
    assert (store / "pluto/26v1/published/build/a.csv").read_text() == "a"


def test_builds_can_be_rewritten_and_deleted_whole(tmp_path):
    store = tmp_path / "store"
    store.mkdir()
    builds_conn, _, _, plan_conn = _stores(store)
    lock = _dir(tmp_path, "lock", {"recipe.lock.yml": "x"}) / "recipe.lock.yml"
    plan_conn.push_versioned(
        "pluto", BUILD_ID, source_path=lock, target_path="recipe.lock.yml"
    )
    plan_conn.push_versioned(
        "pluto", BUILD_ID, source_path=lock, target_path="recipe.lock.yml"
    )
    for content in ("1", "2"):
        src = _dir(tmp_path, f"src{content}", {"a.csv": content})
        builds_conn.push_versioned("pluto", BUILD_ID, build_path=src, connector_args={})
        builds_conn.push_versioned(
            "pluto", BUILD_ID, build_path=src, connector_args={"merge": True}
        )
    assert (store / f"builds/pluto/{BUILD_ID}/build/a.csv").read_text() == "2"

    with pytest.raises(ValueError, match="timestamp"):
        builds_conn.delete_build("pluto", "20261205T1432")
    builds_conn.delete_build("pluto", BUILD_ID)
    assert builds_conn.list_versions("pluto") == []


def test_promote_writes_draft_metadata_once(tmp_path):
    store = tmp_path / "store"
    _promote(
        tmp_path,
        {"build": {"build_metadata.json": '{"version": "26v1"}'}},
    )
    md = json.loads(
        (store / "pluto/26v1/draft/1-first/build/build_metadata.json").read_text()
    )
    assert md == {
        "version": "26v1",
        "draft_revision_name": "1-first",
        "build_id": BUILD_ID,
    }
    # the build's own copy is left as it was
    assert json.loads(
        (store / f"builds/pluto/{BUILD_ID}/build/build_metadata.json").read_text()
    ) == {"version": "26v1"}


def _publish(tmp_path, **kwargs):
    store = tmp_path / "store"
    builds_conn, drafts_conn, published_conn, _ = _stores(store)
    with (
        patch.object(
            build_connector, "get_drafts_default_connector", return_value=drafts_conn
        ),
        patch.object(
            build_connector,
            "get_published_default_connector",
            return_value=published_conn,
        ),
        patch.object(
            published, "get_published_default_connector", return_value=published_conn
        ),
        patch.object(drafts, "get_drafts_default_connector", return_value=drafts_conn),
        patch.object(published.product_versions, "validate_version"),
    ):
        return published.publish("pluto", "26v1", **kwargs)


def test_a_patch_is_a_new_version(tmp_path):
    store = tmp_path / "store"
    store.mkdir()
    _, drafts_conn, _, _ = _stores(store)
    src = _dir(
        tmp_path,
        "src",
        {"build/a.csv": "a", "build/build_metadata.json": '{"version": "26v1"}'},
    )
    drafts_conn.push_versioned("pluto", "26v1.1-first", source_path=src)

    assert _publish(tmp_path) == PublishKey("pluto", "26v1")
    with pytest.raises(ValueError, match="already exists"):
        _publish(tmp_path)
    with pytest.raises(ValueError, match="already published"):
        _publish(tmp_path, skip_version_validation=True)
    assert _publish(tmp_path, is_patch=True) == PublishKey("pluto", "26v1.0.1")

    def md(version):
        return json.loads(
            (store / f"pluto/{version}/published/build/build_metadata.json").read_text()
        )

    assert md("26v1") == {"version": "26v1"}
    assert md("26v1.0.1") == {"version": "26v1.0.1"}


def _keys(bucket: str) -> set[str]:
    return {o["Key"] for o in s3.list_objects(bucket, "")}


@pytest.mark.usefixtures("create_buckets", "own_builds_bucket")
def test_builds_and_plans_go_to_the_builds_bucket_and_promote_across(tmp_path):
    s3.client().create_bucket(Bucket=BUILDS_BUCKET)
    builds_conn = connectors.create_builds_connector()
    plan_conn = connectors.create_plan_connector()
    drafts_conn = connectors.create_drafts_connector()
    lock = _dir(tmp_path, "lock", {"recipe.lock.yml": "x"}) / "recipe.lock.yml"
    plan_conn.push_versioned(
        "pluto", BUILD_ID, source_path=lock, target_path="recipe.lock.yml"
    )
    src = _dir(tmp_path, "src", {"a.csv": "a", "build_metadata.json": "{}"})
    builds_conn.push_versioned("pluto", BUILD_ID, build_path=src, connector_args={})

    assert _keys(BUILDS_BUCKET) == {
        f"pluto/{BUILD_ID}/plan/recipe.lock.yml",
        f"pluto/{BUILD_ID}/build/a.csv",
        f"pluto/{BUILD_ID}/build/build_metadata.json",
    }
    assert builds_conn.list_versions("pluto") == [BUILD_ID]
    assert plan_conn.list_versions("pluto") == [BUILD_ID]
    assert connectors.get_builds("pluto") == [BUILD_ID]

    metadata = MagicMock(version="26v1")
    with (
        patch.object(builds, "get_build_metadata", return_value=metadata),
        patch.object(builds, "get_builds_default_connector", return_value=builds_conn),
        patch.object(builds, "get_drafts_default_connector", return_value=drafts_conn),
        patch.object(
            builds.drafts, "get_drafts_default_connector", return_value=drafts_conn
        ),
    ):
        builds.promote_to_draft("pluto", BUILD_ID, draft_revision_summary="first")
    assert _keys(PUBLISHING_BUCKET) == {
        "pluto/26v1/draft/1-first/plan/recipe.lock.yml",
        "pluto/26v1/draft/1-first/build/a.csv",
        "pluto/26v1/draft/1-first/build/build_metadata.json",
    }

    builds_conn.delete_build("pluto", BUILD_ID)
    assert _keys(BUILDS_BUCKET) == set()

"""The DigitalOcean -> Azure copy (apps/dagster/migration.py): plan into the manifest, copy per
partition, re-plan, copy only what's new.

The stack has one S3 (the gateway), so DigitalOcean is three buckets of its own, do-recipes,
do-private and do-publishing, named in the plan's config; the runner's DO_S3_* already point
at the gateway. The test seeds them:
- db-cdbg (a product partition) publishes 24v1 (build_metadata.json: migtest_a 1, and
  migtest_pub 1 from edm.publishing.published, which isn't a recipe), 24v2
  (source_data_versions.csv: migtest_b 2) and 24v3 (neither file); a draft and a build.
- datasets migtest_a 0 and 1, migtest_b 2 and 3, migtest_pub 1; raw/ for migtest_a 1.
- FacDB's HRA facility list at do-private/hra/..., where DigitalOcean has it, though the
  template now reads edm-recipes/inbox/hra/...
- a private dataset, migtest_private 26c: one zip, no config.json, and the zero-byte folder
  placeholder the console leaves. It lands in the inbox, edm-recipes/inbox/migtest_private/26c/,
  where `source: edm.private` reads it; on a private bucket of its own (DigitalOcean's layout),
  edm.private reads datasets/ at its root.

Only the published versions, the versions they used (and migtest_a 1's raw files) and the
HRA inbox file arrive. Then 24v5 is published with migtest_b 3: re-planning adds just those
rows, pending, and re-running copies only them."""

import json

import pytest
from conftest import RUNNER, Stack

MANIFEST = "do_azure_migration.items"
PRODUCT = "db-cdbg"
PUBLISHED = "cdbg"  # its name on Azure
DATASETS = ("migtest_a", "migtest_b", "migtest_pub")
PRIVATE = "migtest_private"
HRA = "hra/facilities/HRA_Buildings_AIMS_2025.xlsx"
SOURCE_BUCKETS = {
    "source_recipes_bucket": "do-recipes",
    "source_private_bucket": "do-private",
    "source_publishing_bucket": "do-publishing",
}

_CREATE_BUCKETS = """
import sys
from dcpy.utils import s3
client = s3.client()
existing = s3.list_buckets()
for bucket in sys.argv[1:]:
    if bucket not in existing:
        client.create_bucket(Bucket=bucket)
"""


def _config(dataset: str, version: str) -> str:
    return json.dumps(
        {
            "id": dataset,
            "version": version,
            "run_details": {"timestamp": "2024-01-02T00:00:00"},
        }
    )


def _metadata(*inputs: dict) -> str:
    return json.dumps({"recipe": {"inputs": {"datasets": list(inputs)}}})


SEED = {
    "do-publishing": {
        f"{PRODUCT}/publish/24v1/build_metadata.json": _metadata(
            {"id": "migtest_a", "version": "1", "source": "edm.recipes.datasets"},
            {"id": "migtest_pub", "version": "1", "source": "edm.publishing.published"},
        ),
        f"{PRODUCT}/publish/24v1/cdbg.csv": "a,b\n1,2\n",
        f"{PRODUCT}/publish/24v2/source_data_versions.csv": "schema_name,v\nmigtest_b,2\n",
        f"{PRODUCT}/publish/24v2/cdbg.csv": "a,b\n3,4\n",
        f"{PRODUCT}/publish/24v3/cdbg.csv": "a,b\n5,6\n",
        f"{PRODUCT}/draft/24v4/1-init/cdbg.csv": "draft",
        f"{PRODUCT}/build/branch/cdbg.csv": "build",
    },
    "do-recipes": {
        **{
            f"datasets/{d}/{v}/{name}": body
            for d, v in (
                ("migtest_a", "0"),
                ("migtest_a", "1"),
                ("migtest_b", "2"),
                ("migtest_b", "3"),
                ("migtest_pub", "1"),
            )
            for name, body in (("config.json", _config(d, v)), (f"{d}.csv", f"{d} {v}"))
        },
        "raw/migtest_a/2024-01-02T00:00:00/config.json": _config("migtest_a", "1"),
        "raw/migtest_a/2024-01-02T00:00:00/migtest_a.zip": "raw",
    },
    "do-private": {
        HRA: "hra",
        f"datasets/{PRIVATE}/26c/": "",
        f"datasets/{PRIVATE}/26c/outputs.zip": "private zip",
    },
}

PLANNED = {
    ("publishing", f"{PRODUCT}/publish/24v1/"),
    ("publishing", f"{PRODUCT}/publish/24v2/"),
    ("publishing", f"{PRODUCT}/publish/24v3/"),
    ("datasets", "datasets/migtest_a/1/"),
    ("datasets", "datasets/migtest_b/2/"),
    ("raw", "raw/migtest_a/2024-01-02T00:00:00/"),
    ("inbox", HRA),
    ("private", f"datasets/{PRIVATE}/26c/"),
}
COPIED_PUBLISHING = [
    f"{PUBLISHED}/24v1/published/build/build_metadata.json",
    f"{PUBLISHED}/24v1/published/build/cdbg.csv",
    f"{PUBLISHED}/24v2/published/build/cdbg.csv",
    f"{PUBLISHED}/24v2/published/build/source_data_versions.csv",
    f"{PUBLISHED}/24v3/published/build/cdbg.csv",
]
COPIED_RECIPES = [
    "ingest/datasets/migtest_a/1/config.json",
    "ingest/datasets/migtest_a/1/migtest_a.csv",
    "ingest/datasets/migtest_b/2/config.json",
    "ingest/datasets/migtest_b/2/migtest_b.csv",
    "ingest/raw/migtest_a/2024-01-02T00:00:00/config.json",
    "ingest/raw/migtest_a/2024-01-02T00:00:00/migtest_a.zip",
]


def _clear(stack: Stack) -> None:
    for bucket, objects in SEED.items():
        for prefix in {k.split("/")[0] + "/" for k in objects}:
            stack.clear_blob(bucket, prefix)
    stack.clear_blob("edm-publishing", f"{PUBLISHED}/")
    for d in DATASETS:
        stack.clear_blob("edm-recipes", f"ingest/datasets/{d}/")
        stack.clear_blob("edm-recipes", f"ingest/raw/{d}/")
    stack.clear_blob("edm-recipes", "inbox/hra/")
    stack.clear_blob("edm-recipes", f"inbox/{PRIVATE}/")
    stack.sql("de_apps", "drop schema if exists do_azure_migration cascade")
    stack.sql(
        "dagster",
        "delete from dynamic_partitions where partitions_def_name in "
        f"('migrated_recipes', '{PUBLISHED}__published')",
    )


def _materialize(stack: Stack, asset: str, config: dict, partition: str = "") -> None:
    args = ["--partition", partition] if partition else []
    stack.dagster(
        "asset", "materialize", "-m", "definitions", "-a", "defs", "--select", asset,
        *args, "--config-json", json.dumps({"ops": {asset: {"config": config}}}),
    )  # fmt: skip


def _plan(stack: Stack) -> None:
    _materialize(stack, "migration_plan", {"versions_since": "", **SOURCE_BUCKETS})


def _copy(stack: Stack, asset: str, partition: str, **config) -> None:
    _materialize(stack, asset, {"execute": True, **config}, partition)


def _copy_all(stack: Stack) -> None:
    _copy(stack, "migrated_products", PRODUCT)
    for partition in _recipe_partitions(stack):
        _copy(stack, "migrated_recipes", partition)


def _rows(stack: Stack) -> dict[tuple[str, str], str]:
    found = stack.sql("de_apps", f"select area, source_prefix, status from {MANIFEST}")
    return {(area, prefix): status for area, prefix, status in found}


def _recipe_partitions(stack: Stack) -> list[str]:
    found = stack.sql(
        "dagster",
        "select partition from dynamic_partitions "
        "where partitions_def_name = 'migrated_recipes' order by partition",
    )
    return [r[0] for r in found]


def _arrived(stack: Stack) -> tuple[list[str], list[str], list[str]]:
    recipes = [
        k
        for d in DATASETS
        for area in ("datasets", "raw")
        for k in stack.list_blob("edm-recipes", f"ingest/{area}/{d}/")
    ]
    return (
        stack.list_blob("edm-publishing", f"{PUBLISHED}/"),
        sorted(recipes),
        stack.list_blob("edm-recipes", "inbox/hra/")
        + stack.list_blob("edm-recipes", f"inbox/{PRIVATE}/"),
    )


def _private_versions(stack: Stack, *env: str) -> str:
    """edm.private's versions of PRIVATE, through the CLI, with the runner's env plus `env`."""
    opts = [arg for e in env for arg in ("-e", e)]
    out = stack.run(
        "exec", "-T", *opts, RUNNER, "python", "-m", "dcpy.gde",
        "lifecycle", "connectors", "get_versions", "edm.private", PRIVATE,
    ).stdout  # fmt: skip
    return out.strip().splitlines()[-1]


@pytest.fixture
def seeded(stack: Stack):
    stack.exec(RUNNER, "python", "-c", _CREATE_BUCKETS, *SEED)
    _clear(stack)
    for bucket, objects in SEED.items():
        for key, body in objects.items():
            stack.put_blob(bucket, key, body)
    yield stack
    _clear(stack)


def test_plan_copy_replan(seeded: Stack):
    stack = seeded

    # Plan: one pending row per folder (or inbox file), and a partition per dataset.
    _plan(stack)
    assert _rows(stack) == {k: "pending" for k in PLANNED}
    assert _recipe_partitions(stack) == [
        "hra_facilities",
        "migtest_a",
        "migtest_b",
        PRIVATE,
    ]

    # A dry run copies nothing and changes no row.
    _materialize(stack, "migrated_products", {}, PRODUCT)
    assert _arrived(stack) == ([], [], [])
    assert set(_rows(stack).values()) == {"pending"}

    # Copy every partition: only published versions and the versions they used arrive.
    _copy_all(stack)
    assert _arrived(stack) == (
        COPIED_PUBLISHING,
        COPIED_RECIPES,
        [f"inbox/{HRA}", f"inbox/{PRIVATE}/26c/outputs.zip"],
    )
    # A recipe input with `source: edm.private` reads the inbox on Azure, and datasets/ at the
    # root of a private bucket of its own.
    assert _private_versions(stack) == "['26c']"
    assert _private_versions(stack, "PRIVATE_BUCKET=do-private") == "['26c']"
    assert _rows(stack) == {k: "copied" for k in PLANNED}
    copied_at = stack.list_blob_times("edm-recipes", "ingest/datasets/migtest_b/")

    # Re-planning keeps statuses.
    _plan(stack)
    assert _rows(stack) == {k: "copied" for k in PLANNED}

    # A new published version, with a new input: only its rows are pending, and only they're
    # copied.
    stack.put_blob("do-publishing", f"{PRODUCT}/publish/24v5/cdbg.csv", "a,b\n7,8\n")
    stack.put_blob(
        "do-publishing",
        f"{PRODUCT}/publish/24v5/source_data_versions.csv",
        "schema_name,v\nmigtest_b,3\n",
    )
    _plan(stack)
    new = {
        ("publishing", f"{PRODUCT}/publish/24v5/"),
        ("datasets", "datasets/migtest_b/3/"),
    }
    assert _rows(stack) == {
        **{k: "copied" for k in PLANNED},
        **{k: "pending" for k in new},
    }
    _copy_all(stack)
    published, recipes, _ = _arrived(stack)
    assert published == sorted(
        [
            *COPIED_PUBLISHING,
            f"{PUBLISHED}/24v5/published/build/cdbg.csv",
            f"{PUBLISHED}/24v5/published/build/source_data_versions.csv",
        ]
    )
    assert recipes == sorted(
        [
            *COPIED_RECIPES,
            "ingest/datasets/migtest_b/3/config.json",
            "ingest/datasets/migtest_b/3/migtest_b.csv",
        ]
    )
    after = stack.list_blob_times("edm-recipes", "ingest/datasets/migtest_b/")
    assert {k: after[k] for k in copied_at} == copied_at
    assert set(_rows(stack).values()) == {"copied"}

    # Verify: every copied row checks out against its stamped source ETags.
    _copy(stack, "migrated_products", PRODUCT, verify=True)
    assert {
        status for (area, _), status in _rows(stack).items() if area == "publishing"
    } == {"verified"}

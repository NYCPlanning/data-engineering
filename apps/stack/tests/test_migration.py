"""The DigitalOcean -> Azure copy (apps/dagster/migration.py), as a smoke test: plan, copy one
product partition and one dataset partition, and check what arrived and the manifest.

The logic (root set, re-planning, completeness, verify, edm.private's resolution) is covered
by python/gde/test/test_migrate_*.py and the manifest's SQL by
apps/dcpy_integration_tests/gde/test_migrate_manifest.py; this checks the wiring in the stack.

The stack has one S3 (the gateway), so DigitalOcean is do-recipes, do-private and
do-publishing, named in the plan's config; the runner's DO_S3_* already point at the gateway.
Seeded: db-cdbg 24v1, published with migtest_a 1; migtest_a 0 (older, unused) and 1; and a
private dataset of the same id, migtest_a 26c (one zip, no config.json), which goes to the
inbox. The three materializations run in process, through the tests' session in the runner
(conftest.Stack.python), where the definitions are already loaded."""

import json

import pytest
from conftest import Stack

PRODUCT = "db-cdbg"
PUBLISHED = "cdbg"  # its name on Azure
DATASET = "migtest_a"
SOURCE_BUCKETS = {
    "source_recipes_bucket": "do-recipes",
    "source_private_bucket": "do-private",
    "source_publishing_bucket": "do-publishing",
}


def _config(version: str, year: str) -> str:
    return json.dumps(
        {
            "id": DATASET,
            "version": version,
            "run_details": {"timestamp": f"{year}-01-02T00:00:00"},
        }
    )


SEED = {
    "do-publishing": {
        f"{PRODUCT}/publish/24v1/source_data_versions.csv": f"schema_name,v\n{DATASET},1\n",
        f"{PRODUCT}/publish/24v1/cdbg.csv": "a,b\n1,2\n",
    },
    "do-recipes": {
        f"datasets/{DATASET}/0/config.json": _config("0", "2023"),
        f"datasets/{DATASET}/1/config.json": _config("1", "2024"),
        f"datasets/{DATASET}/1/{DATASET}.csv": "a\n1\n",
    },
    "do-private": {f"datasets/{DATASET}/26c/outputs.zip": "private zip"},
}
# Where the test writes at the destination, cleared before and after.
DEST = {
    "products": [f"{PUBLISHED}/"],
    "recipes": [
        f"ingest/datasets/{DATASET}/",
        f"ingest/raw/{DATASET}/",
        f"inbox/{DATASET}/",
    ],
}

# Seed: {"seed": {bucket: {key: body}}, "clear": {bucket: [prefix]}} on stdin. Buckets are
# created, and the prefixes emptied first.
_SEED = """
import json, sys
from dcpy.utils import s3
spec = json.load(sys.stdin)
client = s3.client()
existing = s3.list_buckets()
for bucket in spec["seed"]:
    if bucket not in existing:
        client.create_bucket(Bucket=bucket)
for bucket, prefixes in spec["clear"].items():
    if bucket not in existing and bucket not in spec["seed"]:
        continue
    for prefix in prefixes:
        pages = client.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix)
        for page in pages:
            for o in page.get("Contents", []):
                client.delete_object(Bucket=bucket, Key=o["Key"])
for bucket, objects in spec["seed"].items():
    for key, body in objects.items():
        client.put_object(Bucket=bucket, Key=key, Body=body.encode())
"""
# The act, in this stack's Dagster instance: with a plan config, plan; with a product and a
# dataset, copy those partitions of each copy asset.
_MATERIALIZE = """
import json, sys
from dagster import DagsterInstance, materialize
import definitions  # noqa: F401  dcpy.gde.setup(), as the code location does
from migration import migration_plan, migrated_products, migrated_recipes
plan_config, product, dataset = json.loads(sys.argv[1]), sys.argv[2], sys.argv[3]
copy = {"execute": True}
steps = [(migration_plan, None, plan_config)] if plan_config is not None else []
if product:
    steps += [(migrated_products, product, copy), (migrated_recipes, dataset, copy)]
with DagsterInstance.get() as instance:
    for asset, partition, config in steps:
        materialize(
            [asset], instance=instance, partition_key=partition,
            run_config={"ops": {asset.key.to_user_string(): {"config": config}}},
        )
"""
_LIST = """
import json, sys
from dcpy.utils import s3
client = s3.client()
found = []
for bucket, prefixes in json.loads(sys.argv[1]).items():
    for prefix in prefixes:
        pages = client.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix)
        for page in pages:
            found += [f"{bucket}/{o['Key']}" for o in page.get("Contents", [])]
print(json.dumps(sorted(found)))
"""


def _reset(stack: Stack, seed: dict) -> None:
    # The do-* buckets are the test's own.
    clear = {
        **DEST,
        **{bucket: [f"{PRODUCT}/", "datasets/", "raw/"] for bucket in SEED},
    }
    stack.python(_SEED, input=json.dumps({"seed": seed, "clear": clear}))
    stack.sql("de_apps", "drop schema if exists do_azure_migration cascade")
    stack.sql(
        "dagster",
        "delete from dynamic_partitions where partitions_def_name = 'migrated_recipes'",
    )


@pytest.fixture
def seeded(stack: Stack):
    _reset(stack, SEED)
    yield stack
    _reset(stack, {})


def test_plan_and_copy(seeded: Stack):
    stack = seeded
    copies = "migration_copies_after_plan"
    stack.python(_MATERIALIZE, json.dumps(SOURCE_BUCKETS), "", "")
    # After the plan, the nightly sensor asks to copy the pending partitions; the schedule
    # re-plans.
    pending = stack.sensor_tick(copies)["partitions"]
    assert {f"migrated_products:{PRODUCT}", f"migrated_recipes:{DATASET}"} <= set(
        pending
    )
    [replan] = stack.schedule_tick("migration_plan_nightly")["requests"]
    assert replan["assets"] == ["migration_plan"]

    stack.python(_MATERIALIZE, "null", PRODUCT, DATASET)
    after = set(stack.sensor_tick(copies)["partitions"])
    assert not {f"migrated_products:{PRODUCT}", f"migrated_recipes:{DATASET}"} & after

    arrived = json.loads(stack.python(_LIST, json.dumps(DEST)))
    assert arrived == [
        f"products/{PUBLISHED}/24v1/published/build/cdbg.csv",
        f"products/{PUBLISHED}/24v1/published/build/source_data_versions.csv",
        f"recipes/inbox/{DATASET}/26c/outputs.zip",
        f"recipes/ingest/datasets/{DATASET}/1/config.json",
        f"recipes/ingest/datasets/{DATASET}/1/{DATASET}.csv",
    ]
    rows = stack.sql(
        "de_apps",
        "select area, source_prefix, status from do_azure_migration.items "
        f"where key in ('{PRODUCT}', '{DATASET}') order by 1, 2",
    )
    assert rows == [
        ["datasets", f"datasets/{DATASET}/1/", "copied"],
        ["private", f"datasets/{DATASET}/26c/", "copied"],
        ["publishing", f"{PRODUCT}/publish/24v1/", "copied"],
    ]

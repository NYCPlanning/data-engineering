"""The migration assets' wiring: the plan registers recipe partitions, a dry run records no
materialization, a copy that finishes does, and one with failures fails. dcpy.gde.migrate_runs
is faked: its own tests cover planning and copying."""

from pathlib import Path

import migration
import pytest
import yaml
from dagster import AssetKey, DagsterInstance, build_sensor_context, materialize

from dcpy.gde import migrate_do_to_azure as engine
from dcpy.gde import migrate_manifest, migrate_root_set, migrate_runs


@pytest.fixture
def fakes(monkeypatch):
    calls: dict = {"copy": []}
    monkeypatch.setenv("DCPY_CATALOG_PG_URL", "postgresql://fake")
    monkeypatch.setattr(migrate_manifest, "ensure_schema", lambda: None)
    monkeypatch.setattr(migrate_manifest, "totals", lambda **_: [])
    monkeypatch.setattr(engine, "dagster_clients", lambda buckets=None: ("src", "dst"))

    def plan(source, buckets, *, recipes_root_folder):
        calls["plan"] = buckets
        rows = [
            migrate_manifest.Row(
                area, key, "1", "b", f"{key}/", "d", f"{key}/", 1, 1, "f"
            )
            for area, key in (
                ("datasets", "dpr_parks"),
                ("inbox", "hra_facilities"),
                ("publishing", "db-pluto"),
            )
        ]
        return migrate_runs.Planned(migrate_root_set.RootSet(), {}, rows)

    def copy(
        source, dest, key, *, products, execute_, verify, workers, recipes_root_folder
    ):
        calls["copy"].append((key, products, execute_))
        result = migrate_runs.Copied([], executed=execute_)
        if key == "broken":
            result.failures.append("broken/: boom")
        return result

    monkeypatch.setattr(migrate_runs, "plan", plan)
    monkeypatch.setattr(migrate_runs, "copy", copy)
    return calls


def _materializations(instance, key: str) -> int:
    return len(instance.fetch_materializations(AssetKey(key), limit=100).records)


def test_plan_registers_recipe_partitions(fakes):
    with DagsterInstance.ephemeral() as instance:
        config = {
            "ops": {
                "migration_plan": {"config": {"source_recipes_bucket": "do-recipes"}}
            }
        }
        assert materialize(
            [migration.migration_plan], instance=instance, run_config=config
        ).success
        assert instance.get_dynamic_partitions("migrated_recipes") == [
            "dpr_parks",
            "hra_facilities",
        ]
        assert fakes["plan"].source_recipes == "do-recipes"


def test_dry_run_records_nothing(fakes):
    with DagsterInstance.ephemeral() as instance:
        result = materialize(
            [migration.migrated_products], instance=instance, partition_key="db-pluto",
            selection=[migration.migrated_products],
        )  # fmt: skip
        assert result.success
        assert fakes["copy"] == [("db-pluto", True, False)]
        assert _materializations(instance, "migrated_products") == 0


def test_execute_materializes(fakes):
    with DagsterInstance.ephemeral() as instance:
        instance.add_dynamic_partitions("migrated_recipes", ["dpr_parks", "broken"])
        config = {"ops": {"migrated_recipes": {"config": {"execute": True}}}}
        assert materialize(
            [migration.migrated_recipes], instance=instance, partition_key="dpr_parks",
            run_config=config,
        ).success  # fmt: skip
        assert _materializations(instance, "migrated_recipes") == 1
        failed = materialize(
            [migration.migrated_recipes], instance=instance, partition_key="broken",
            run_config=config, raise_on_error=False,
        )  # fmt: skip
        assert not failed.success
        assert _materializations(instance, "migrated_recipes") == 1


def test_products_partitions():
    assert "db-pluto" in migration.products_partitions.get_partition_keys()
    assert "db-checkbook" not in migration.products_partitions.get_partition_keys()


def test_copies_run_one_at_a_time():
    """Both copy assets are in the `migration` pool, which dagster.yaml limits to one run, for
    backfills too: they run on the implicit asset job, so a job's tags or executor wouldn't
    apply."""
    assert migration.migrated_products.op.pool == migration.POOL
    assert migration.migrated_recipes.op.pool == migration.POOL
    with open(Path(migration.__file__).parent / "dagster.yaml") as f:
        pools = yaml.safe_load(f)["concurrency"]["pools"]
    assert pools == {"granularity": "run", "default_limit": 1}


def test_copies_after_plan(fakes, monkeypatch):
    """After a plan, an execute: true run for each partition with pending or failed rows, once
    per plan; keys that aren't partitions are left out."""
    asked = []

    def keys(*, products, statuses=None, conn_url=None):
        asked.append((products, tuple(statuses)))
        return ["db-pluto", "db-nowhere"] if products else ["dpr_parks"]

    monkeypatch.setattr(migrate_manifest, "keys", keys)
    sensor = migration.migration_copies_after_plan
    with DagsterInstance.ephemeral() as instance:
        assert (
            "hasn't materialized" in sensor(build_sensor_context(instance)).skip_message
        )
        assert materialize([migration.migration_plan], instance=instance).success

        result = sensor(build_sensor_context(instance))
        requests = {(r.asset_selection[0].to_user_string(), r.partition_key): r for r in
                    result.run_requests}  # fmt: skip
        assert set(requests) == {
            ("migrated_products", "db-pluto"),
            ("migrated_recipes", "dpr_parks"),
        }
        assert requests[("migrated_recipes", "dpr_parks")].run_config == {
            "ops": {"migrated_recipes": {"config": {"execute": True}}}
        }
        assert set(asked) == {
            (True, ("pending", "failed")),
            (False, ("pending", "failed")),
        }

        again = sensor(build_sensor_context(instance, cursor=result.cursor))
        assert "No migration_plan materialization" in again.skip_message

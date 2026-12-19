"""Ingest template dependencies in the Dagster definitions: a child's asset depends on its
parents', shares their partitions, and is requested once per version every parent has."""

from unittest import mock

import pytest
from dagster import (
    AssetKey,
    AssetsDefinition,
    DagsterInstance,
    Definitions,
    evaluate_automation_conditions,
)

from dcpy.lifecycle import connectivity, events
from dcpy.lifecycle.ingest.run import IngestResult
from dcpy.lifecycle.launch import IngestRequest
from dcpy.lifecycle.scripts import ingest as ingest_script
from ingest import assets
from ingest.job import ingest_job, run_config


def key(ds: str) -> AssetKey:
    return AssetKey(["ingest", ds])


@pytest.fixture
def templates(tmp_path, monkeypatch):
    """Write templates ({id: yaml}) into the template directory the definitions read."""
    monkeypatch.setattr(connectivity, "template_directory", lambda: tmp_path)
    assets.dependency_graph.cache_clear()

    def write(**found: str) -> None:
        for id, body in found.items():
            if body.startswith("depends_on: [") and "source:" not in body:
                # a child reads its first parent, unless the test says otherwise
                parent = body.removeprefix("depends_on: [").split(",")[0].split("]")[0]
                body += f"source: {{type: edm.recipes.datasets, key: {parent}}}\n"
            (tmp_path / f"{id}.yml").write_text(f"id: {id}\n{body}")

    yield write
    assets.dependency_graph.cache_clear()


def make_defs() -> Definitions:
    datasets = assets.dataset_templates()
    return Definitions(
        assets=[*assets.dataset_specs(datasets), *assets.child_assets(datasets)],
        sensors=assets.automation_sensors(datasets),
    )


def archive_with_ingest_job(instance: DagsterInstance, template: str, version: str):
    """Run the ingest job, as a schedule or de-tools would, with dcpy's ingest stubbed out:
    it reports what dcpy archived."""
    result = IngestResult(
        template=template,
        version=version,
        archived=[events.ArchivedVersion(template, version)],
    )
    with mock.patch.object(ingest_script, "run_request", return_value=result):
        request = IngestRequest(template=template, version=version, push=True)
        assert ingest_job.execute_in_process(
            run_config=run_config(request), instance=instance
        ).success


def test_child_asset_depends_on_its_parents_and_shares_their_partitions(templates):
    templates(
        libraries="",
        validation="depends_on: [libraries]\n",
        supplemented="depends_on: [validation]\n",
        other="",
    )
    graph = make_defs().resolve_asset_graph()

    assert graph.get(key("validation")).parent_keys == {key("libraries")}
    assert graph.get(key("supplemented")).parent_keys == {key("validation")}
    assert graph.get(key("other")).parent_keys == set()
    assert graph.get(key("validation")).is_executable
    assert not graph.get(key("libraries")).is_executable  # reported, as before
    names = {
        ds: graph.get(key(ds)).partitions_def.name  # type: ignore[union-attr]
        for ds in ["libraries", "validation", "supplemented", "other"]
    }
    assert names == {
        "libraries": "ingest__libraries",
        "validation": "ingest__libraries",
        "supplemented": "ingest__libraries",
        "other": "ingest__other",
    }
    assert graph.get(key("validation")).automation_condition is not None
    assert graph.get(key("libraries")).automation_condition is None
    # Children in their own group: the UI's lineage hides edges inside a collapsed group.
    groups = {ds: graph.get(key(ds)).group_name for ds in names}
    assert groups == {
        "libraries": "ingest",
        "validation": "ingest_dependents",
        "supplemented": "ingest_dependents",
        "other": "ingest",
    }


def test_one_automation_sensor_targets_every_child_each_in_its_pool(templates):
    templates(
        libraries="",
        validation="depends_on: [libraries]\n",
        supplemented="depends_on: [validation]\n",
        evictions="",
        geocoded="depends_on: [evictions]\n",
    )
    defs = make_defs()
    (sensor,) = defs.sensors  # type: ignore[misc]
    assert sensor.name == "ingest_automation"
    assert sensor.asset_selection.resolve(defs.resolve_asset_graph()) == {  # type: ignore[union-attr]
        key("validation"),
        key("supplemented"),
        key("geocoded"),
    }
    pools = {
        a.key.path[-1]: a.op.pool
        for a in defs.assets or []
        if isinstance(a, AssetsDefinition)
    }
    assert pools == {
        "validation": "ingest:validation",
        "supplemented": "ingest:supplemented",
        "geocoded": "ingest:geocoded",
    }


def test_no_children_no_sensor(templates):
    templates(libraries="", other="")
    assert list(make_defs().sensors or []) == []


@pytest.mark.parametrize(
    "child",
    [
        "depends_on: [a, b]\n",  # a and b's schemes differ
        "depends_on: [a]\nversion_scheme: date\n",  # not its parent's
        "depends_on: [nope]\n",
        "depends_on: [child]\n",
        "depends_on: [a]\nsource: {type: api, key: a}\n",  # not a read of the parent
    ],
)
def test_invalid_dependencies_leave_a_reported_asset_without_automation(
    templates, child
):
    templates(a="version_scheme: school_year\n", b="", child=child)
    defs = make_defs()
    graph = defs.resolve_asset_graph()
    node = graph.get(key("child"))
    assert node.parent_keys == set()
    assert not node.is_executable
    assert node.automation_condition is None
    assert node.partitions_def.name == "ingest__child"  # type: ignore[union-attr]
    assert list(defs.sensors or []) == []
    assert "child" in assets.dependency_graph().errors


class Daemon:
    """Ticks the automation sensor the way the daemon does: over its selection, with its
    cursor."""

    def __init__(self, defs: Definitions, instance: DagsterInstance):
        self.defs, self.instance = defs, instance
        self.cursors: dict = {}

    def tick(self) -> dict[str, set]:
        requested = {}
        for sensor in self.defs.sensors or []:
            result = evaluate_automation_conditions(
                defs=self.defs,
                instance=self.instance,
                asset_selection=sensor.asset_selection,  # type: ignore[union-attr]
                cursor=self.cursors.get(sensor.name),
            )
            self.cursors[sensor.name] = result.cursor
            for k in sensor.asset_selection.resolve(  # type: ignore[union-attr]
                self.defs.resolve_asset_graph()
            ):
                if partitions := result.get_requested_partitions(k):
                    requested[k.path[-1]] = set(partitions)
        return requested


def test_child_requested_once_per_version_when_every_parent_has_it(templates):
    templates(a="", b="", child="depends_on: [a, b]\n")
    defs = make_defs()
    child_asset = next(
        a
        for a in defs.assets or []
        if isinstance(a, AssetsDefinition) and key("child") in a.keys
    )
    assert child_asset.partitions_def.name == "ingest__a"  # type: ignore[union-attr]
    daemon = Daemon(defs, DagsterInstance.ephemeral())
    # the first tick is an initial evaluation: it requests nothing
    assert daemon.tick() == {}

    archive_with_ingest_job(daemon.instance, "a", "v1")
    assert daemon.tick() == {}, "b doesn't have v1"

    archive_with_ingest_job(daemon.instance, "b", "v1")
    assert daemon.tick() == {"child": {"v1"}}

    # the next tick doesn't request it again
    assert daemon.tick() == {}


def test_a_chain_is_requested_in_one_tick(templates):
    """One sensor sees the whole chain: validation will be requested, so supplemented is too,
    in the same tick (one run, validation's step first)."""
    templates(
        libraries="",
        validation="depends_on: [libraries]\n",
        supplemented="depends_on: [validation]\n",
    )
    daemon = Daemon(make_defs(), DagsterInstance.ephemeral())
    assert daemon.tick() == {}

    archive_with_ingest_job(daemon.instance, "libraries", "v1")
    assert daemon.tick() == {"validation": {"v1"}, "supplemented": {"v1"}}
    assert daemon.tick() == {}


def test_materializing_a_child_partition_ingests_it_at_that_version(templates):
    templates(libraries="", validation="depends_on: [libraries]\n")
    defs = make_defs()
    instance = DagsterInstance.ephemeral()
    instance.add_dynamic_partitions("ingest__libraries", ["v1"])
    stub = IngestResult(template="validation", version="v1")
    with mock.patch.object(ingest_script, "run_request", return_value=stub) as ingest:
        result = defs.resolve_implicit_global_asset_job_def().execute_in_process(
            instance=instance,
            partition_key="v1",
            asset_selection=[key("validation")],
        )
    assert result.success
    (request,), _ = ingest.call_args
    assert request == IngestRequest(template="validation", version="v1", push=True)
    assert instance.get_materialized_partitions(key("validation")) == {"v1"}

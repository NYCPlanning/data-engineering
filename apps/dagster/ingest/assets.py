"""Dataset assets: one per dataset an ingest template archives, keyed `ingest/<dataset>`.

A partition is a version. Partitions are dynamic: a version's key is added when it's archived,
by the ingest job or the mirror sensor (reporting.py). Datasets linked by template dependencies
(`depends_on`, dcpy.lifecycle.ingest.dependencies) share one partitions definition, their
family root's: a child's versions are its parents'.

Most dataset assets aren't materialized directly; their materializations are reported. A child
(a template with valid dependencies) is a real asset: it depends on its parents' assets, and
materializing its partition v runs the child's ingest at version v, whose source reads the
parents at v. Its automation condition is eager: once every parent has v, its v is
materialized, once. One sensor, `ingest_automation`, launches those runs for every child. Each
child is in its own pool, `ingest:<template>`, which dagster.yaml limits to one run at a time.
Children are in their own group, so the UI's lineage shows the edge between the groups without
expanding them (it hides edges inside a collapsed group). A template whose dependencies are
invalid (unknown parent, cycle, mixed version schemes) is logged and stays a reported asset,
without parents or automation.
"""

import functools

from run_data import use_run_dir

from dagster import (
    AssetExecutionContext,
    AssetKey,
    AssetSelection,
    AssetSpec,
    AutomationCondition,
    AutomationConditionSensorDefinition,
    DefaultSensorStatus,
    DynamicPartitionsDefinition,
    MaterializeResult,
    multi_asset,
)
from dagster_utils import sensor_interval_seconds
from dcpy.lifecycle import dataset_versions
from dcpy.lifecycle.ingest import dependencies, run
from dcpy.lifecycle.launch import IngestRequest
from dcpy.utils.logging import logger

KEY_PREFIX = "ingest"
# Partitions definitions are stored by name, apart from asset keys, so changing KEY_PREFIX
# keeps the partitions. Never change this: a new name starts with no partitions.
PARTITIONS_DEF_PREFIX = "ingest"
GROUP = "ingest"
DEPENDENTS_GROUP = "ingest_dependents"
AUTOMATION_SENSOR = "ingest_automation"


def asset_key(dataset: str) -> AssetKey:
    return AssetKey([KEY_PREFIX, dataset])


@functools.cache
def dependency_graph() -> dependencies.IngestDependencies:
    deps = dependencies.load()
    for template, why in sorted(deps.errors.items()):
        logger.error(
            f"Ingest template {template}: {why}. Its dependencies aren't wired in Dagster."
        )
    return deps


def partitions_def_name(dataset: str) -> str:
    """The dataset's partitions definition: its family root's."""
    return f"{PARTITIONS_DEF_PREFIX}__{dependency_graph().family(dataset)}"


def partitions_def(dataset: str) -> DynamicPartitionsDefinition:
    return DynamicPartitionsDefinition(name=partitions_def_name(dataset))


def dataset_templates() -> dict[str, str]:
    """{dataset id: the template that archives it}."""
    return {
        ds: template
        for template, datasets in dataset_versions.template_datasets().items()
        for ds in datasets
    }


def _by_template(datasets: dict[str, str]) -> dict[str, list[str]]:
    found: dict[str, list[str]] = {}
    for ds, template in sorted(datasets.items()):
        found.setdefault(template, []).append(ds)
    return found


def dataset_specs(datasets: dict[str, str]) -> list[AssetSpec]:
    """Specs of the datasets whose template has no valid dependencies: reported, never
    materialized here."""
    graph = dependency_graph()
    return [
        AssetSpec(
            key=asset_key(ds),
            partitions_def=partitions_def(ds),
            group_name=GROUP,
            description=f"Archived versions of {ds}, from ingest template {template}.",
            tags={"template": template},
        )
        for ds, template in sorted(datasets.items())
        if not graph.parents(template)
    ]


def pool(template: str) -> str:
    """The child's concurrency pool. No explicit limit: dagster.yaml's default, one run."""
    return f"{KEY_PREFIX}:{template}"


def child_asset(template: str, datasets: list[str], parents: list[str]):
    """The child template's datasets, materialized by ingesting the template at the partition's
    version."""

    @multi_asset(
        name=f"{KEY_PREFIX}__{template}",
        specs=[
            AssetSpec(
                key=asset_key(ds),
                deps=[asset_key(p) for p in parents],
                group_name=DEPENDENTS_GROUP,
                description=f"Archived versions of {ds}, from ingest template {template}, "
                f"ingested at each version of {', '.join(parents)}.",
                tags={"template": template},
                automation_condition=AutomationCondition.eager(),
            )
            for ds in datasets
        ],
        partitions_def=partitions_def(datasets[0]),
        pool=pool(template),
    )
    def ingest_child(context: AssetExecutionContext):
        use_run_dir(context.op_execution_context)
        version = context.partition_key
        request = IngestRequest(template=template, version=version, push=True)
        context.log.info(f"Request: {request.model_dump_json()}")
        result = run.ingest(request)
        context.log.info(
            "Archived "
            + (", ".join(str(a) for a in result.archived) or "nothing")
            + (f" ({result.note})" if result.note else "")
        )
        for ds in datasets:
            location = result.datasets.get(ds)
            yield MaterializeResult(
                asset_key=asset_key(ds),
                metadata={
                    "version": version,
                    "template": template,
                    "store": (location and location.connector) or "",
                    "already_archived": result.already_archived,
                },
            )

    return ingest_child


def child_assets(datasets: dict[str, str]) -> list:
    graph = dependency_graph()
    by_template = _by_template(datasets)
    return [
        child_asset(t, by_template[t], graph.parents(t))
        for t in graph.dependents()
        if t in by_template
    ]


def automation_sensors(datasets: dict[str, str]) -> list:
    """One automation condition sensor over every child. Runs, not backfills. Its runs carry
    Dagster's own tags (dagster/sensor_name, and the pool as .dagster/pool/<pool>), not the
    template's: one run can hold several children, siblings at the same version."""
    graph = dependency_graph()
    by_template = _by_template(datasets)
    keys = [
        asset_key(ds)
        for t in graph.dependents()
        if t in by_template
        for ds in by_template[t]
    ]
    if not keys:
        return []
    return [
        AutomationConditionSensorDefinition(
            name=AUTOMATION_SENSOR,
            target=AssetSelection.assets(*keys),
            default_status=DefaultSensorStatus.RUNNING,
            minimum_interval_seconds=sensor_interval_seconds(),
            emit_backfills=False,
            description="Ingests each child template at each version all its parents "
            "have archived.",
        )
    ]

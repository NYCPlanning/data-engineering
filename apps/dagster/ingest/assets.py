"""Dataset assets: one per dataset an ingest template archives, keyed `ingest/<dataset>`.

A partition is a version. Partitions are dynamic: a version's key is added when it's archived,
by the ingest job or the mirror sensor (reporting.py). Datasets linked by template dependencies
(`depends_on`, dcpy.lifecycle.ingest.dependencies) share one partitions definition, their
family root's: a child's versions are its parents'.

Most dataset assets aren't materialized directly; their materializations are reported. A child
(a template with valid dependencies) is a real asset: it depends on its parents' assets, and
materializing its partition v runs the child's ingest at version v, whose source reads the
parents at v. Its automation condition is eager: once every parent has v, its v is
materialized, once. A sensor per child launches those runs, tagged with the template like every
ingest run. A template whose dependencies are invalid (unknown parent, cycle, mixed version
schemes) is logged and stays a reported asset, without parents or automation.
"""

import functools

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
from dcpy.lifecycle import config as lifecycle_config
from dcpy.lifecycle import dataset_versions
from dcpy.lifecycle.ingest import dependencies
from dcpy.lifecycle.launch import IngestRequest
from dcpy.utils.logging import logger

KEY_PREFIX = "ingest"
GROUP = "ingest"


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
    return f"{KEY_PREFIX}__{dependency_graph().family(dataset)}"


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


def child_asset(template: str, datasets: list[str], parents: list[str]):
    """The child template's datasets, materialized by ingesting the template at the partition's
    version."""

    @multi_asset(
        name=f"{KEY_PREFIX}__{template}",
        specs=[
            AssetSpec(
                key=asset_key(ds),
                deps=[asset_key(p) for p in parents],
                group_name=GROUP,
                description=f"Archived versions of {ds}, from ingest template {template}, "
                f"ingested at each version of {', '.join(parents)}.",
                tags={"template": template},
                automation_condition=AutomationCondition.eager(),
            )
            for ds in datasets
        ],
        partitions_def=partitions_def(datasets[0]),
    )
    def ingest_child(context: AssetExecutionContext):
        from .job import run_request

        version = context.partition_key
        result = run_request(
            context.op_execution_context,
            IngestRequest(template=template, version=version, push=True),
        )
        store = lifecycle_config.connector_name("ingest", "default_datasets_connector")
        for ds in datasets:
            yield MaterializeResult(
                asset_key=asset_key(ds),
                metadata={
                    "version": version,
                    "template": template,
                    "store": store,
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


def automation_sensor_name(template: str) -> str:
    return f"ingest_after_parents__{template}"


def automation_sensors(datasets: dict[str, str]) -> list:
    """One automation condition sensor per child, so its runs carry its template tag (one run
    per template at a time, dagster.yaml). Runs, not backfills."""
    graph = dependency_graph()
    by_template = _by_template(datasets)
    return [
        AutomationConditionSensorDefinition(
            name=automation_sensor_name(t),
            target=AssetSelection.assets(*[asset_key(ds) for ds in by_template[t]]),
            run_tags={"template": t},
            default_status=DefaultSensorStatus.RUNNING,
            minimum_interval_seconds=sensor_interval_seconds(),
            emit_backfills=False,
            description=f"Ingests {t} at each version all its parents have archived.",
        )
        for t in graph.dependents()
        if t in by_template
    ]

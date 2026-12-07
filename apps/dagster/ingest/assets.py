"""Dataset assets: one per dataset an ingest template archives, keyed `ingest/<dataset>`.

A partition is a version. Partitions are dynamic: a version's key is added when it's archived,
by the ingest job or the mirror sensor (reporting.py). Nothing materializes these assets
directly; their materializations are reported.
"""

from dagster import AssetKey, AssetSpec, DynamicPartitionsDefinition
from dcpy.lifecycle import dataset_versions

KEY_PREFIX = "ingest"
GROUP = "ingest"


def asset_key(dataset: str) -> AssetKey:
    return AssetKey([KEY_PREFIX, dataset])


def partitions_def_name(dataset: str) -> str:
    return f"{KEY_PREFIX}__{dataset}"


def dataset_templates() -> dict[str, str]:
    """{dataset id: the template that archives it}."""
    return {
        ds: template
        for template, datasets in dataset_versions.template_datasets().items()
        for ds in datasets
    }


def dataset_specs(datasets: dict[str, str]) -> list[AssetSpec]:
    return [
        AssetSpec(
            key=asset_key(ds),
            partitions_def=DynamicPartitionsDefinition(name=partitions_def_name(ds)),
            group_name=GROUP,
            description=f"Archived versions of {ds}, from ingest template {template}.",
            tags={"template": template},
        )
        for ds, template in sorted(datasets.items())
    ]

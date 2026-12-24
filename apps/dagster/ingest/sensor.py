"""The mirror sensor: archives that landed outside Dagster (the dcpy CLI, GitHub Actions, a bulk
copy) become partitions and materializations of the dataset assets.

dcpy says what's archived (dataset_versions.archived_since: the version catalog when it's
configured, every dataset per tick; otherwise the store's listing, a batch of datasets per tick,
round-robin). Versions the asset already has a materialization for are skipped.
"""

from dagster import (
    DefaultSensorStatus,
    SensorEvaluationContext,
    SensorResult,
    sensor,
)
from dagster_utils import sensor_interval_seconds
from dcpy.lifecycle import dataset_versions

from . import reporting

SENSOR_NAME = "ingest_mirror"
SOURCE = "mirror"


def make_mirror_sensor(datasets: list[str]):
    @sensor(
        name=SENSOR_NAME,
        minimum_interval_seconds=sensor_interval_seconds(),
        default_status=DefaultSensorStatus.RUNNING,
        description="Reports archived versions as partitions of the dataset assets, for "
        "archives Dagster didn't write.",
    )
    def ingest_mirror(context: SensorEvaluationContext) -> SensorResult:
        # Evaluated in the code server (the runner), which has the stores' credentials.
        found = dataset_versions.archived_since(datasets, context.cursor)
        new, skipped = reporting.unreported(context.instance, found.archived)
        if skipped:
            context.log.warning(
                f"Skipped {len(skipped)} version(s) that can't be partition keys: "
                f"{', '.join(skipped)}"
            )
        context.log.info(
            f"{found.listed_from}: {len(found.datasets)} dataset(s), "
            f"{sum(len(v) for v in found.archived.values())} version(s), {len(new)} new"
        )
        return SensorResult(
            cursor=found.cursor,
            dynamic_partitions_requests=reporting.partition_requests(
                context.instance, new
            ),
            asset_events=[
                reporting.materialization(
                    a, source=SOURCE, listed_from=found.listed_from
                )
                for a in new
            ],
        )

    return ingest_mirror

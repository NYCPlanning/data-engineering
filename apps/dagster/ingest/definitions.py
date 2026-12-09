from dagster import Definitions
from dcpy.lifecycle.ingest import groups

from .assets import automation_sensors, child_assets, dataset_specs, dataset_templates
from .job import ingest_job
from .schedules import make_schedules
from .sensor import make_mirror_sensor

_datasets = dataset_templates()

defs = Definitions(
    assets=[*dataset_specs(_datasets), *child_assets(_datasets)],
    jobs=[ingest_job],
    sensors=[make_mirror_sensor(sorted(_datasets)), *automation_sensors(_datasets)],
    schedules=make_schedules(groups.groups()),
)

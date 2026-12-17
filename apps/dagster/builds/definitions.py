from dagster import Definitions

from . import assets
from .jobs import (
    build_job,
    distribute_job,
    package_job,
    promote_job,
    publish_job,
    published_grid_job,
)
from .postgres_schemas import (
    postgres_schemas,
    postgres_schemas_daily,
    sync_postgres_schemas,
)
from .schedules import published_grid_daily
from .sensors import make_approvals_sensor, make_mirror_sensor

_products = assets.buildable_products()

defs = Definitions(
    assets=[
        *(spec for p in _products for spec in assets.product_specs(p)),
        *(assets.destination_spec(d) for d in assets.destinations(_products)),
        postgres_schemas,
    ],
    jobs=[
        build_job,
        promote_job,
        publish_job,
        package_job,
        distribute_job,
        published_grid_job,
        sync_postgres_schemas,
    ],
    sensors=[make_mirror_sensor(_products), make_approvals_sensor(_products)],
    schedules=[published_grid_daily, postgres_schemas_daily],
)

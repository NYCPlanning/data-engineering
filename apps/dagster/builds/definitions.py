from dagster import Definitions

from . import assets
from .checks import live_version_definitions
from .jobs import (
    build_job,
    collect_job,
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
from .sensors import (
    make_approvals_sensor,
    make_auto_distribute_sensor,
    make_inbox_sensor,
    make_mirror_sensor,
)

_products = assets.buildable_products()
# Products we don't build: no drafts, and the inbox sensor collects their uploads.
_collected = assets.collected_products()
_destinations = assets.destinations(_products)
# Package assets: datasets packaged in the build (recipes' package sections) and datasets
# with destinations.
_distribution = assets.distribution_specs(
    _destinations, assets.packaged_in_build(_products)
)

_defs = Definitions(
    assets=[
        *(
            spec
            for p in _products
            for spec in assets.product_specs(p, collected=p in _collected)
        ),
        *_distribution,
        postgres_schemas,
    ],
    jobs=[
        build_job,
        collect_job,
        promote_job,
        publish_job,
        package_job,
        distribute_job,
        published_grid_job,
        sync_postgres_schemas,
    ],
    sensors=[
        make_mirror_sensor(_products, {s.key for s in _distribution}),
        make_approvals_sensor(_products),
        make_inbox_sensor(_collected),
        make_auto_distribute_sensor(_products),
    ],
    schedules=[published_grid_daily, postgres_schemas_daily],
)

# Whether each destination that states its live version (Open Data) has the one last pushed.
defs = Definitions.merge(_defs, live_version_definitions(_destinations))

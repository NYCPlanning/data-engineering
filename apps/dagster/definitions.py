"""The data-engineering code location: ingest, the version catalog's refresh, product
builds (build, promote, publish, package_datasets, distribute), our apps' database schemas, and the temporary
DigitalOcean -> Azure copy.

Served by the runner (apps/docker/entrypoints/dagster-runner.sh); workspace.yaml loads it for
local use. DCP's setup runs first: the ingest definitions read the registered ingest groups, and
every run process loads this module."""

import dcpy.gde

dcpy.gde.setup()

from app_schemas import (  # noqa: E402
    app_db_schemas,
    app_db_schemas_job,
    app_db_schemas_pending,
    downgrade_app_schema,
)
from builds import definitions as builds  # noqa: E402
from migration import assets as migration_assets  # noqa: E402
from migration import (  # noqa: E402
    migration_copies_after_plan,
    migration_plan_job,
    migration_plan_nightly,
)
from run_data import lifecycle_run_dirs  # noqa: E402

from catalog import (  # noqa: E402
    destination_versions,
    destination_versions_nightly,
    version_catalog,
    version_catalog_daily,
)
from dagster import Definitions  # noqa: E402
from ingest import definitions as ingest  # noqa: E402

defs = Definitions.merge(
    ingest.defs,
    builds.defs,
    Definitions(
        assets=[
            version_catalog,
            destination_versions,
            app_db_schemas,
            *migration_assets,
        ],
        schedules=[
            version_catalog_daily,
            destination_versions_nightly,
            migration_plan_nightly,
        ],
        sensors=[
            app_db_schemas_pending,
            migration_copies_after_plan,
            lifecycle_run_dirs,
        ],
        # downgrade_app_schema is manual only: no schedule or sensor targets it.
        jobs=[app_db_schemas_job, downgrade_app_schema, migration_plan_job],
    ),
)

"""The data-engineering code location: ingest, the version catalog's refresh, and product
builds (build, promote, publish, distribute).

Served by the runner (apps/docker/entrypoints/dagster-runner.sh); workspace.yaml loads it for
local use. DCP's setup runs first: the ingest definitions read the registered ingest groups, and
every run process loads this module."""

import dcpy.gde

dcpy.gde.setup()

from builds import definitions as builds  # noqa: E402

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
        assets=[version_catalog, destination_versions],
        schedules=[version_catalog_daily, destination_versions_nightly],
    ),
)

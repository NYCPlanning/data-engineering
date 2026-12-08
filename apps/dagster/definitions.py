"""The data-engineering code location: ingest and the version catalog's refresh; builds come
later.

Served by the runner (apps/docker/entrypoints/dagster-runner.sh); workspace.yaml loads it for
local use. DCP's setup runs first: the ingest definitions read the registered ingest groups, and
every run process loads this module."""

import dcpy.gde

dcpy.gde.setup()

from catalog import version_catalog, version_catalog_daily  # noqa: E402
from dagster import Definitions  # noqa: E402
from ingest.definitions import defs as ingest_defs  # noqa: E402

defs = Definitions.merge(
    ingest_defs,
    Definitions(assets=[version_catalog], schedules=[version_catalog_daily]),
)

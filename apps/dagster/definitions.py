"""The data-engineering code location: ingest and the version catalog's refresh; builds come
later.

Served by the runner (apps/docker/entrypoints/dagster-runner.sh); workspace.yaml loads it for
local use."""

from catalog import version_catalog, version_catalog_daily
from dagster import Definitions
from ingest.definitions import defs as ingest_defs

defs = Definitions.merge(
    ingest_defs,
    Definitions(assets=[version_catalog], schedules=[version_catalog_daily]),
)

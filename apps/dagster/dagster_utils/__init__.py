"""Settings shared across the code location."""

import os

# Every sensor's minimum interval. The stack sets a few seconds so tests don't wait on ticks.
SENSOR_INTERVAL_ENV_VAR = "DAGSTER_SENSOR_INTERVAL_SECONDS"
DEFAULT_SENSOR_INTERVAL_SECONDS = 60


def sensor_interval_seconds() -> int:
    return int(
        os.environ.get(SENSOR_INTERVAL_ENV_VAR) or DEFAULT_SENSOR_INTERVAL_SECONDS
    )

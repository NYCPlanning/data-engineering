"""Settings shared across the code location."""

import os

# Every sensor's minimum interval. The stack sets a few seconds so tests don't wait on ticks.
SENSOR_INTERVAL_ENV_VAR = "DAGSTER_SENSOR_INTERVAL_SECONDS"
DEFAULT_SENSOR_INTERVAL_SECONDS = 60


def sensor_interval_seconds() -> int:
    return int(
        os.environ.get(SENSOR_INTERVAL_ENV_VAR) or DEFAULT_SENSOR_INTERVAL_SECONDS
    )


# auto_distribute's default status: stopped unless this is set (the stack sets it). Once someone
# starts or stops the sensor in the UI, that wins.
AUTO_DISTRIBUTE_ENV_VAR = "DAGSTER_AUTO_DISTRIBUTE"


def auto_distribute_on() -> bool:
    return os.environ.get(AUTO_DISTRIBUTE_ENV_VAR, "").lower() in {"1", "true", "on"}

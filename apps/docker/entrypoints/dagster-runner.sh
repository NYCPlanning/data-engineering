#!/bin/bash
# Dagster code server for the single data-engineering code location (apps/dagster/definitions.py).
# The webserver/daemon app (entrypoints/dagster.sh with DAGSTER_CODE_SERVER_HOST) connects to it on
# port 4000. With the default run launcher, runs execute as subprocesses of this server, so they
# need the same instance storage (DAGSTER_PG_URL) as the webserver.
set -e

entrypoints="$(dirname "$(realpath "$0")")"
source "${entrypoints}/dagster-common.sh"

# Lifecycle scratch on the runner (dcpy.lifecycle.run_dirs, input_cache): each run's own dir,
# deleted once it's over (a failed run's after 6 hours or when another run starts, so it can be
# re-executed from the failed op meanwhile), and an input cache shared by runs, capped at 3 GiB,
# which keeps an input only if it's under a quarter of that (DCPY_LIFECYCLE_CACHE_MAX_ENTRY_GIB).
# Defaults here, not in the deployment: they go when runs move to scaled jobs. The environment
# can still override each.
export DCPY_LIFECYCLE_DATA_DIR="${DCPY_LIFECYCLE_DATA_DIR:-/tmp/dcpy-lifecycle}"
export DCPY_LIFECYCLE_RUNS_DIR="${DCPY_LIFECYCLE_RUNS_DIR:-/tmp/dcpy-lifecycle/runs}"
export DCPY_LIFECYCLE_CACHE_DIR="${DCPY_LIFECYCLE_CACHE_DIR:-/tmp/dcpy-lifecycle/cache}"
export DCPY_LIFECYCLE_CACHE_MAX_GIB="${DCPY_LIFECYCLE_CACHE_MAX_GIB:-3}"
export DAGSTER_RUN_DIR_KEEP_FAILED_SECONDS="${DAGSTER_RUN_DIR_KEEP_FAILED_SECONDS:-21600}"

# The proxy on port 4000 spawns the API server that loads our code. That server shuts down after
# --heartbeat-ttl seconds without a heartbeat from the proxy (default 30, missed under load), and
# the proxy doesn't spawn another. A longer ttl makes that rarer; when it happens anyway, the
# watchdog stops the code server, so the container exits and is restarted.
dagster code-server start -h 0.0.0.0 -p 4000 -m definitions -a defs \
    --location-name data-engineering --heartbeat-ttl 300 &
server=$!
trap 'kill -TERM "${server}" 2>/dev/null' TERM INT

python "${entrypoints}/dagster_runner_check.py" --watch "${server}" &

set +e
wait "${server}"
status=$?
# A trapped signal ends `wait` early: wait again until the server has shut down.
while kill -0 "${server}" 2>/dev/null; do
    wait "${server}"
    status=$?
done
exit "${status}"

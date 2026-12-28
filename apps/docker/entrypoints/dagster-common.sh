#!/bin/bash
# Shared setup for the Dagster entrypoints. Source it; don't run it.

cd /app/data-engineering/apps/dagster

# The ingest code location reads templates from TEMPLATE_DIR, which defaults to a path relative to
# the repo root - not where we run from.
export TEMPLATE_DIR="${TEMPLATE_DIR:-/app/data-engineering/ingest_templates}"

# Postgres instance storage when configured; otherwise Dagster's default SQLite under DAGSTER_HOME,
# so the app still starts with no secrets.
if [ -n "${DAGSTER_PG_URL}" ]; then
    cp dagster.yaml "${DAGSTER_HOME}/dagster.yaml"
    # Captured run logs in the builds bucket; without it they stay on the runner's disk.
    if [ -n "${BUILDS_BUCKET:-}" ] && [ -n "${AWS_S3_ENDPOINT:-}" ]; then
        printf '\n' >> "${DAGSTER_HOME}/dagster.yaml"
        cat dagster-compute-logs.yaml >> "${DAGSTER_HOME}/dagster.yaml"
    fi
    # Instance settings for one deployment only, e.g. the local stack's short daemon intervals.
    if [ -f "${DAGSTER_INSTANCE_EXTRA:-}" ]; then
        cat "${DAGSTER_INSTANCE_EXTRA}" >> "${DAGSTER_HOME}/dagster.yaml"
    fi
else
    rm -f "${DAGSTER_HOME}/dagster.yaml"
    echo "DAGSTER_PG_URL not set: using SQLite storage in ${DAGSTER_HOME} (not persisted)" >&2
fi

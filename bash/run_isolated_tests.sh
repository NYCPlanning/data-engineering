#!/bin/bash

PARENT_DIR=$(dirname "$(readlink -f "$0")")
cd "$PARENT_DIR/.."

# Mirrors the "dcpy main pytests" step in
# .github/workflows/test_helper.yml - keep both in sync.
#
# `uv sync --all-packages` (the default local dev setup) installs every dcpy-* package
# into one shared venv, so a package's tests can pass by silently importing a sibling
# package that was never declared as a real dependency (e.g. dcpy.utils importing
# dcpy.lifecycle would work by accident, even though nothing should depend on
# dcpy-lifecycle - it's the top of the hierarchy). Re-syncing the same venv scoped to
# just one package at a time (uv sync --package dcpy-X) actually prunes it, so tests
# like each package's test_package_boundary.py only pass when the boundary is real.
#
# Runs every package regardless of earlier failures, then exits non-zero at the end if
# anything failed, same as bash/run_mypy.sh.

# Computed from python/*/pyproject.toml rather than hardcoded, so a newly added
# workspace package is picked up without editing this file.
PACKAGES=()
for pyproject in python/*/pyproject.toml; do
    PACKAGES+=("$(basename "$(dirname "$pyproject")")")
done

# GDAL/geosupport-backed functionality lives behind each package's own "geo" extra (see
# python/{lifecycle,data,utils,gde}/pyproject.toml) rather than being a hard dependency, so a
# plain `uv sync --package dcpy-X` for these won't install it - but their test suites
# exercise it for real: dcpy.lifecycle.ingest.validate's gpd.GeoDataFrame usage,
# dcpy.data.compare's spatial comparisons, dcpy.utils.test_datastores's geo fixtures, and
# dcpy.gde.connectors.usfws_wetlands's shapefile read. dcpy-services keeps Alembic behind its
# "migrations" extra (only apps/dagster runs migrations); its tests exercise the runner.
declare -A EXTRA_ARGS=(
    [lifecycle]="--extra geo"
    [data]="--extra geo"
    [utils]="--extra geo"
    [gde]="--extra geo"
    [services]="--extra migrations"
)

FAILED=()

for pkg in "${PACKAGES[@]}"; do
    echo "=== uv sync --package dcpy-$pkg ${EXTRA_ARGS[$pkg]:-} ==="
    # shellcheck disable=SC2086
    uv sync --package "dcpy-$pkg" ${EXTRA_ARGS[$pkg]:-} || {
        FAILED+=("$pkg (sync)")
        continue
    }

    if [ ! -d "python/$pkg/test" ]; then
        continue
    fi

    echo "=== pytest python/$pkg/test ==="
    uv run --no-sync python3 -m pytest "python/$pkg/test" -v || FAILED+=("$pkg")
done

if [ ${#FAILED[@]} -ne 0 ]; then
    echo
    echo "isolated pytest failed on: ${FAILED[*]}"
    exit 1
fi

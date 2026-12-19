#!/bin/bash
# Runs inside de-dagster-runner (see template_build.sh): template's build, the steps
# .github/workflows/template_build.yml used to run on a GitHub runner, then its end-to-end tests.
# Extra args go to pytest.
set -euo pipefail

# The stack's build engine (the runner's env has BUILD_ENGINE_SERVER), in template's build
# database from dcpy/gde/postgres_schemas.yml, as Dagster's build job does, and a schema of its
# own. dbt's profile wants the connection in parts.
BUILD_ENGINE_DB="$(python -c 'from dcpy.gde import postgres_schemas; print(postgres_schemas.build_database("template"))')"
export BUILD_ENGINE_DB
export BUILD_ENGINE_SCHEMA=db_template
export BUILD_ENGINE_HOST=postgres BUILD_ENGINE_PORT=5432
export BUILD_ENGINE_USER=de_build BUILD_ENGINE_PASSWORD=de_build
export BUILD_ENGINE="${BUILD_ENGINE_SERVER}/${BUILD_ENGINE_DB}"

repo=/app/data-engineering
cd "${repo}/products/template"

# DCP's CLI (python -m dcpy.gde): dcpy.gde.setup(), then DCPY_SETUP_EXTRA's stack connectors.
echo "== plan"
# Word splitting is intended: TEMPLATE_PLAN_ARGS is a command line.
# shellcheck disable=SC2086
python -m dcpy.gde lifecycle builds plan ${TEMPLATE_PLAN_ARGS:-recipe} --output-path recipe.lock.yml
build_id="$(yq '.build_name' recipe.lock.yml)"
echo "build id: ${build_id}"

echo "== load"
python -m dcpy.gde lifecycle builds load load --recipe-path recipe.lock.yml

echo "== transform"
python -m build_scripts.transform

echo "== export"
output_path="$(python -m dcpy.gde lifecycle builds export export --recipe-path recipe.lock.yml \
    | tee /dev/stderr | grep "Export completed:" | cut -d' ' -f3)"
python -m build_scripts.export

echo "== upload"
python -m dcpy.gde lifecycle builds build upload "${output_path}" --recipe-path recipe.lock.yml

echo "== end-to-end tests"
# The image doesn't ship pytest.
python -c "import pytest" 2>/dev/null || uv pip install --system --quiet pytest
cd "${repo}"
TEMPLATE_BUILD_ID="${build_id}" python -m pytest products/template -m end_to_end \
    -p no:cacheprovider -v "$@"

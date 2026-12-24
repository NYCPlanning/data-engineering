#!/bin/bash
# Build template in the stack and run its end-to-end tests: plan, load, transform, export and
# upload in the runner, against the stack's PostGIS (database template) and blob storage, from the inputs in
# seed/seed.zip. Nothing reaches DigitalOcean, Azure or a real build database. Extra args go to
# pytest.
#   apps/stack/template_build.sh
#   TEMPLATE_PLAN_ARGS="recipe --version 25Q1" apps/stack/template_build.sh
set -euo pipefail

source "$(dirname "$0")/compose.sh"

"${compose[@]}" up -d --wait --quiet-pull
exec "${compose[@]}" exec -T -e TEMPLATE_PLAN_ARGS de-dagster-runner \
    bash /app/data-engineering/apps/stack/template_build_in_runner.sh "$@"

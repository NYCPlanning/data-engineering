#!/bin/bash
# Bring the stack up (or refresh it) and run its integration tests. Extra args go to pytest.
#   apps/stack/test.sh                   # de-apps:local, repo mounted
#   DE_APPS_IMAGE=<image> apps/stack/test.sh
#   STACK_COMPOSE_OVERLAYS=docker-compose.image.yml DE_APPS_IMAGE=<image> apps/stack/test.sh
set -euo pipefail

dir="$(cd "$(dirname "$0")" && pwd)"
compose=(docker compose -f "${dir}/docker-compose.yml")
IFS=: read -ra overlays <<< "${STACK_COMPOSE_OVERLAYS:-}"
for overlay in ${overlays[@]+"${overlays[@]}"}; do
    compose+=(-f "${dir}/${overlay}")
done
export STACK_COMPOSE_OVERLAYS="${STACK_COMPOSE_OVERLAYS:-}"

"${compose[@]}" up -d --wait --quiet-pull
exec "${PYTHON:-python3}" -m pytest "${dir}/tests" -p no:cacheprovider "$@"

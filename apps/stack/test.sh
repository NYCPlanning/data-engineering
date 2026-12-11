#!/bin/bash
# Bring the stack up (or refresh it) and run its integration tests. Extra args go to pytest.
#   apps/stack/test.sh                   # de-apps:local, repo mounted
#   DE_APPS_IMAGE=<image> apps/stack/test.sh
#   STACK_COMPOSE_OVERLAYS=docker-compose.image.yml DE_APPS_IMAGE=<image> apps/stack/test.sh
set -euo pipefail

source "$(dirname "$0")/compose.sh"

"${compose[@]}" up -d --wait --quiet-pull
exec "${PYTHON:-python3}" -m pytest "${dir}/tests" -p no:cacheprovider --durations=0 "$@"

#!/bin/bash
# Build a product in the running stack, as de-tools launches it, and follow the runner's log until
# the run ends. Exits with the run's status.
#
#   apps/stack/build_product.sh <product> [version]
#
# product: its folder under products/ (pluto, zoningtaxlots, cscl, ...). version: blank for the
# version the recipe resolves. RECIPE picks another recipe file (e.g. RECIPE=recipe-minor),
# STACK_BUILD_TIMEOUT the seconds to wait (default 4 hours). Inputs come from wherever the
# runner's input stores point: the seed by default, DigitalOcean with docker-compose.real-inputs.yml
# (see README.md). Set STACK_COMPOSE_OVERLAYS as for `up` (e.g.
# docker-compose.image.yml:docker-compose.real-inputs.yml), so compose finds the same services.
set -euo pipefail

product="${1:?usage: $0 <product> [version]}"
version="${2:-}"
source "$(dirname "${BASH_SOURCE[0]}")/compose.sh"
runner=de-dagster-runner

if ! "${compose[@]}" ps --status running --services 2>/dev/null | grep -qx "${runner}"; then
    echo "The stack isn't running. Start it first (apps/stack/README.md)." >&2
    exit 1
fi

setup_extra="$("${compose[@]}" exec -T "${runner}" printenv DCPY_SETUP_EXTRA || true)"
case "${setup_extra}" in
    *setup_real_inputs) echo "Inputs: DigitalOcean, read-only (docker-compose.real-inputs.yml)" ;;
    *) echo "Inputs: the stack's seed. For real inputs, see README.md (docker-compose.real-inputs.yml)." ;;
esac

# The product's build database (dcpy/gde/postgres_schemas.yml), if it builds on Postgres and the
# stack's server doesn't have it yet. Creates missing databases only.
"${compose[@]}" exec -T "${runner}" python -m dcpy.gde postgres-schemas ensure

request="$(python3 -c '
import json, sys
product, version, recipe = sys.argv[1:4]
request = {"product": product}
if version:
    request["version"] = version
if recipe:
    request["recipe_file"] = recipe
print(json.dumps(request))
' "${product}" "${version}" "${RECIPE:-}")"

# The runner's log has the run's output (each op's commands: bash, dbt, ...), from now on.
"${compose[@]}" logs --follow --no-log-prefix --since "$(date -u +%Y-%m-%dT%H:%M:%SZ)" \
    "${runner}" &
logs=$!
trap 'kill "${logs}" 2>/dev/null || true' EXIT

# Launched from de-tools, through dcpy's launch helper and the Dagster run backend: the same path
# as the build page. Run links point at the host's port.
echo "Launching build ${request}"
"${compose[@]}" exec -T -e DAGSTER_PUBLIC_URL=http://127.0.0.1:3000 de-tools \
    python /app/data-engineering/apps/stack/launch.py build "${request}" \
    --url http://de-dagster:3000 --timeout "${STACK_BUILD_TIMEOUT:-14400}"

# Sourced by test.sh and template_build.sh: sets `compose` to the stack's docker compose command,
# plus any overlays in STACK_COMPOSE_OVERLAYS (colon-separated; relative to apps/stack, or absolute).
dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
compose=(docker compose -f "${dir}/docker-compose.yml")
IFS=: read -ra overlays <<< "${STACK_COMPOSE_OVERLAYS:-}"
for overlay in ${overlays[@]+"${overlays[@]}"}; do
    case "${overlay}" in
        /*) compose+=(-f "${overlay}") ;;
        *) compose+=(-f "${dir}/${overlay}") ;;
    esac
done
export STACK_COMPOSE_OVERLAYS="${STACK_COMPOSE_OVERLAYS:-}"

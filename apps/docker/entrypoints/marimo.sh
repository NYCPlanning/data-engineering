#!/bin/bash
# marimo's notebook editor for de-tools, on 127.0.0.1:2718 under /notebooks, behind
# tools-proxy.sh. Edits notebooks in MARIMO_NOTEBOOK_DIR (default /notebooks, an Azure Files share
# on de-tools, so they survive new revisions). At each start, the repo's notebooks/marimo is copied
# in file by file, never over an existing file: notebooks added to the repo show up, and edits to
# the copies are kept.
set -euo pipefail

if [ -z "${MARIMO_PASSWORD:-}" ]; then
    echo "MARIMO_PASSWORD isn't set: refusing to start marimo without a password" >&2
    exit 1
fi

notebook_dir="${MARIMO_NOTEBOOK_DIR:-/notebooks}"
# dcpy's TEMPLATE_DIR default is relative to the working directory: point it at the image's
# templates, as dagster-common.sh does.
export TEMPLATE_DIR="${TEMPLATE_DIR:-/app/data-engineering/ingest_templates}"
seed=/app/data-engineering/notebooks/marimo

mkdir -p "${notebook_dir}"
if [ -d "${seed}" ]; then
    (cd "${seed}" && find . \( -name __pycache__ -o -name __marimo__ \) -prune -o -type f -print) |
        while IFS= read -r f; do
            [ -e "${notebook_dir}/${f}" ] && continue
            mkdir -p "$(dirname "${notebook_dir}/${f}")"
            cp "${seed}/${f}" "${notebook_dir}/${f}"
            echo "seeded ${f#./}"
        done
fi

# marimo refuses websockets (so, kernels) from an origin it doesn't recognize, and behind Azure's
# ingress and the proxy it doesn't recognize the app's public one. MARIMO_ALLOW_ORIGINS:
# space-separated origins, e.g. https://de-tools.itd-data.dcp.nycnet.
origins=()
for o in ${MARIMO_ALLOW_ORIGINS:-}; do
    origins+=(--allow-origins "${o}")
done

cd "${notebook_dir}"
# The password goes in on stdin, not argv, so it isn't in the process list. --quiet drops the
# startup banner, which prints the URL with the password in it; warnings and errors still log.
exec marimo --quiet edit "${notebook_dir}" \
    --headless \
    --host 127.0.0.1 \
    --port 2718 \
    --base-url /notebooks \
    --skip-update-check \
    --no-sandbox \
    ${origins[@]+"${origins[@]}"} \
    --token-password-file - <<<"${MARIMO_PASSWORD}"

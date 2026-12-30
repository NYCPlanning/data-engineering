#!/bin/sh
# de-tools' proxy: nginx on :8080 in front of the QA app (qa.sh, :8501) and marimo (marimo.sh,
# :2718), its sidecars on localhost. See nginx/tools-proxy.conf. POSIX sh, so it also runs in the
# stack's nginx:alpine stand-in.
set -e

conf="$(cd "$(dirname "$0")/.." && pwd)/nginx/tools-proxy.conf"
exec nginx -e stderr -c "${conf}" -g 'daemon off;'

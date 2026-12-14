#!/bin/bash
# QA streamlit app. Run from apps/qa so its .streamlit/config.toml applies.
set -e

# dcpy's TEMPLATE_DIR default is relative to the working directory: point it at the image's
# templates, as dagster-common.sh does.
export TEMPLATE_DIR="${TEMPLATE_DIR:-/app/data-engineering/ingest_templates}"
cd /app/data-engineering/apps/qa
exec streamlit run src/index.py \
    --server.port=8501 \
    --server.address=0.0.0.0 \
    --server.fileWatcherType=none

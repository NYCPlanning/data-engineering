# Shared image for the data-engineering apps (qa, marimo, dagster), pushed to ACR as
# de-apps:latest. The repo is baked in at /app/data-engineering with every app's dependencies
# installed, so each app is just a startup script: apps/docker/entrypoints/<app>.sh.
#
# Build from the repo root:
#   docker build -f apps/docker/Dockerfile -t de-apps .
# What's copied in is allowlisted by Dockerfile.dockerignore (next to this file).

# Resolve third-party requirements in a throwaway stage, so the install layer below is only
# rebuilt when uv.lock actually changes - not on every code change.
FROM nycplanning/build-geosupport:latest AS requirements
WORKDIR /src
COPY . .
RUN uv export --frozen --no-dev --no-hashes --no-emit-workspace \
        --package dcpy-app-qa \
        --package dcpy-app-dagster \
        --package dcpy-app-notebook-server \
        -o /requirements.txt


FROM nycplanning/build-geosupport:latest

# nginx for de-tools' proxy container (entrypoints/tools-proxy.sh). A couple of MB.
RUN apt-get update && \
    apt-get install -y --no-install-recommends nginx && \
    rm -rf /var/lib/apt/lists/*

COPY --from=requirements /requirements.txt /tmp/requirements.txt
RUN uv pip install --system -r /tmp/requirements.txt

WORKDIR /app/data-engineering
COPY . .

# Editable, so dcpy resolves repo-relative paths (product-metadata/, products/) from here.
RUN uv pip install --system --no-deps $(for d in python/*/; do printf -- '-e %s ' "$d"; done) && \
    chmod +x apps/docker/entrypoints/*.sh

# Products' dbt packages, installed here where the network is open: builds don't download them
# (the build environment's outbound HTTPS is intercepted). Product scripts run `dbt deps` only when
# dbt_packages/ is missing. VERSION and VERSION_TYPE only satisfy dbt_project.yml's env_var()s.
RUN for f in products/*/packages.yml; do \
        (cd "$(dirname "$f")" && VERSION=image VERSION_TYPE=image dbt deps) || exit 1; \
    done

# DuckDB's spatial extension, for the same reason: dcpy and dbt-duckdb run `INSTALL spatial`, which
# finds it here instead of downloading it.
RUN python -c "import duckdb; duckdb.connect().install_extension('spatial')"

# DCP's connectors, version schemes and ingest groups for any dcpy process (docs/dcpy/README.md).
ENV DCPY_SETUP=dcpy.gde:setup

ENV DAGSTER_HOME=/opt/dagster/dagster_home
RUN mkdir -p ${DAGSTER_HOME}

EXPOSE 3000 4000 8080 8501

# The commit the image was built from, so a running app can say what it's running. Last, so a new
# SHA doesn't invalidate the layers above.
ARG GIT_SHA=unknown
ENV GIT_SHA=${GIT_SHA}
LABEL org.opencontainers.image.revision=${GIT_SHA}

CMD ["echo", "Specify an app entrypoint, e.g. apps/docker/entrypoints/qa.sh"]

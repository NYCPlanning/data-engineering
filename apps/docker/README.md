# de-apps image (Azure Container Apps)

One image for the data-engineering apps: `nycplanning/build-geosupport` with this repo baked in
at `/app/data-engineering` and every app's dependencies installed (`dcpy-app-qa`,
`dcpy-app-dagster`, `dcpy-app-notebook-server`, resolved from `uv.lock`). Each app is just a
startup script in `entrypoints/`. Code changes ship by rebuilding the image; nothing is cloned or
mounted at runtime.

```
apps/docker/
├── Dockerfile               # build context is the repo root
├── Dockerfile.dockerignore  # allowlist of what gets copied in
└── entrypoints/
    ├── qa.sh                # streamlit on :8501, served at the root path
    ├── marimo.sh            # de-tools' marimo editor on 127.0.0.1:2718, at /notebooks
    ├── tools-proxy.sh       # de-tools' nginx on :8080 in front of both (nginx/tools-proxy.conf)
    ├── dagster.sh           # webserver on :3000 + daemon; user code from a runner if DAGSTER_CODE_SERVER_HOST is set
    ├── dagster-runner.sh    # code server on :4000 for the data-engineering location; runs execute here
    └── dagster-common.sh    # sourced by both: TEMPLATE_DIR default, dagster.yaml / SQLite fallback
```

## Running locally

From the repo root:

```bash
docker build -f apps/docker/Dockerfile -t de-apps .
docker run --rm --env-file apps/.env -p 8501:8501 de-apps apps/docker/entrypoints/qa.sh
```

Then open http://localhost:8501. See `apps/env.1pw` for the env vars the apps expect.
`apps/stack/` runs de-tools as on Azure, with marimo and the proxy (http://127.0.0.1:18080).

For the Dagster apps with the S3 gateway and Azurite, see `apps/stack/`.

## Publishing to ACR

`.github/workflows/azure_acr_publish.yml` builds and pushes `${AZURE_ACR_LOGIN_SERVER}/de-apps:latest`
on every push to `main` that touches what the image copies in, or on manual dispatch. ACR credentials come from the `de_az_acr` item in the
"Data Engineering" 1Password vault. The new image is pushed only if `apps/stack`'s integration
tests pass on it, run as built (no repo mount; see `apps/stack/README.md`).

## Deploying to Azure Container Apps

Run one revision, one replica — streamlit sessions are in-memory. `de-tools` started as a single
container; it's now three (see [de-tools: QA app and marimo](#de-tools-qa-app-and-marimo)). The
original single-container create, for reference:

```bash
az containerapp create \
  --name de-tools \
  --resource-group rg-azu-e2-dcp-de-nonprod \
  --environment ace-azu-e2-dcp-de-nonprod \
  --image <acr>.azurecr.io/de-apps:latest \
  --command "/app/data-engineering/apps/docker/entrypoints/qa.sh" \
  --target-port 8501 \
  --revision-mode single \
  --min-replicas 1 --max-replicas 1 \
  --env-vars AWS_S3_ENDPOINT=... BUILD_ENGINE_SERVER=... # etc.
```

Use `/_stcore/health` on port 8501 for the QA container's health probe.

`de-tools` reads the same stores as `de-dagster-runner`, so give it the same buckets and layout:
`RECIPES_BUCKET=recipes`, `PUBLISHING_BUCKET=products`, `BUILDS_BUCKET=builds`,
`PRIVATE_BUCKET=recipes`, `RECIPES_BUCKET_ROOT_FOLDER=ingest` (see the runner's env table below). No bucket, folder or
database on Azure has an `edm-` or `db-` name.

The launcher at `/lifecycle` (a page per job, `/lifecycle-<job>`) starts runs on Dagster through its GraphQL API: the run backend `dcpy.gde.setup()` registers (`dcpy.gde.dagster`), behind `dcpy.lifecycle.launch`.
set `DAGSTER_URL` to the webserver as de-tools reaches it (inside the environment,
`http://de-dagster`) and `DAGSTER_PUBLIC_URL` to the address people open
(`https://de-dagster.itd-data.dcp.nycnet`), which run links point at. Unset, the page says so.

Archives written to Azure before `RECIPES_BUCKET_ROOT_FOLDER=ingest` sit at `datasets/` and are no
longer found: so far only `dcp_ct2020`, which needs re-ingesting or moving to `ingest/datasets/`.

The environment has the custom DNS suffix `itd-data.dcp.nycnet` with a wildcard certificate, so
every app is served at `https://<app-name>.itd-data.dcp.nycnet`: this one is
https://de-tools.itd-data.dcp.nycnet. Don't add per-app custom domains under that suffix; Azure
rejects them as already in use by the environment.

Pushing a new `:latest` doesn't by itself create a new revision. To roll out a new image, deploy
it by digest:

```bash
az containerapp update --name de-tools --resource-group rg-azu-e2-dcp-de-nonprod \
  --image <acr>.azurecr.io/de-apps@sha256:<digest> --revision-suffix <short-sha>
```

The publish run's summary prints this command with the digest and SHA filled in. Deploy by digest,
not `:latest`: a revision on `:latest` pulls whatever the tag points to each time a replica
starts, so a later push changes what's running without a deploy.

The image records its commit as `GIT_SHA` (env var, and the `org.opencontainers.image.revision`
label); the QA app shows it on the Connection Checks page. Local builds show `unknown` unless
built with `--build-arg GIT_SHA=$(git rev-parse HEAD)`.

### de-tools: QA app and marimo

`de-tools` is one Container App with three containers from the same image, sharing localhost
(sidecars), at one hostname:

| Container | Entrypoint | Listens on | Serves |
|---|---|---|---|
| `proxy` | `tools-proxy.sh` | `:8080`, the ingress target | nginx (`nginx/tools-proxy.conf`): `/notebooks/` to marimo, everything else to streamlit; websockets upgrade, reads time out after a day |
| `qa` | `qa.sh` | `:8501` | the QA streamlit app, at `/` |
| `marimo` | `marimo.sh` | `127.0.0.1:2718` | marimo's editor, at https://de-tools.itd-data.dcp.nycnet/notebooks/ |

marimo runs `marimo --quiet edit <dir> --headless --host 127.0.0.1 --port 2718 --base-url
/notebooks --skip-update-check --no-sandbox --token-password-file -`, with `MARIMO_PASSWORD` on
stdin: the login page asks for it. Without `MARIMO_PASSWORD` the container exits. Set
`MARIMO_ALLOW_ORIGINS` to the app's public origin (`https://<app-name>.itd-data.dcp.nycnet`;
space-separated for more than one): marimo rejects kernel websockets from an origin it doesn't
recognize, and behind the ingress it doesn't recognize that one. Edit mode over a
directory: the home page lists its notebooks, and you can create, edit and run them.

Notebooks live in `MARIMO_NOTEBOOK_DIR` (default `/notebooks`), an Azure Files share, so they
survive new revisions. At each start `marimo.sh` copies the repo's `notebooks/marimo/` (baked into
the image) into it, file by file, never over an existing file: a notebook added to the repo shows
up on the next revision, and edits to the copies are kept. A changed repo notebook doesn't replace
an existing copy; delete or rename the copy and restart to get the new one. A seeded notebook you
delete comes back at the next start. To keep a notebook in the repo, download it and commit it to
`notebooks/marimo/`.

> [!WARNING]
> marimo runs arbitrary Python as the container, with whatever env the `marimo` container has.
> Give it the same env as `qa` (S3 gateway keys, `BUILD_ENGINE_*`, Socrata, ...) and anyone with
> the password can use, and read, those credentials. Give it less to limit that. Either way, treat
> `MARIMO_PASSWORD` like the credentials it unlocks.

#### Querying Postgres from marimo

`notebooks/marimo/postgres.py` (seeded as `postgres.py`): pick a database and a schema, then query
in a SQL cell, where unqualified names resolve in that schema, then `public`. It connects with the
marimo container's `BUILD_ENGINE_SERVER`, the build user, so nobody sets up credentials; that user
can also write and drop, which we accept for now.

Sizes: on Consumption, the containers' CPU and memory add up to one of the allowed pairs (memory
= 2 × CPU, at most 4 CPU / 8 GiB per app). marimo gets the bulk: each open notebook is a kernel
process, often with geopandas loaded. Below adds up to 2.5 CPU / 5 GiB.

A replica is ready only when all three containers are. If `marimo` crash-loops (e.g. no
`MARIMO_PASSWORD`), the QA app goes out of rotation too, so set the secret before rolling out.

#### For devops: moving de-tools to three containers

1. A file share for the notebooks, registered on the environment (once). Any storage account in
   the resource group works; the share needs a few GB at most.

   ```bash
   az storage share-rm create --resource-group rg-azu-e2-dcp-de-nonprod \
     --storage-account <account> --name de-tools-notebooks --quota 10
   az containerapp env storage set --name ace-azu-e2-dcp-de-nonprod \
     --resource-group rg-azu-e2-dcp-de-nonprod --storage-name de-tools-notebooks \
     --azure-file-account-name <account> --azure-file-account-key <key> \
     --azure-file-share-name de-tools-notebooks --access-mode ReadWrite
   ```

2. The app, from its current definition: `az containerapp show --name de-tools --resource-group
   rg-azu-e2-dcp-de-nonprod -o yaml > de-tools.yaml`, then edit it to match the outline below.
   `update --yaml` replaces the whole template, so keep the existing secrets and the `qa`
   container's env vars (today's single container, renamed `qa`) as they are, and copy what
   marimo should have. `MARIMO_PASSWORD` is new, in 1Password next to the other de-tools secrets.

   ```yaml
   properties:
     configuration:
       activeRevisionsMode: Single
       ingress:
         external: true
         targetPort: 8080          # was 8501: the proxy now takes the ingress
         transport: auto           # http/1.1 + websockets
       secrets:
         # ... the existing secrets, unchanged
         - name: marimo-password
           value: <MARIMO_PASSWORD>
     template:
       containers:
         - name: proxy
           image: <acr>.azurecr.io/de-apps@sha256:<digest>
           command: [/app/data-engineering/apps/docker/entrypoints/tools-proxy.sh]
           resources: {cpu: 0.25, memory: 0.5Gi}
           probes:
             - type: Liveness
               httpGet: {path: /_proxy/health, port: 8080}
             - type: Readiness
               httpGet: {path: /_proxy/health, port: 8080}
         - name: qa
           image: <acr>.azurecr.io/de-apps@sha256:<digest>
           command: [/app/data-engineering/apps/docker/entrypoints/qa.sh]
           resources: {cpu: 0.75, memory: 1.5Gi}
           env:
             # ... the existing env vars, unchanged
           probes:
             - type: Readiness
               httpGet: {path: /_stcore/health, port: 8501}
         - name: marimo
           image: <acr>.azurecr.io/de-apps@sha256:<digest>
           command: [/app/data-engineering/apps/docker/entrypoints/marimo.sh]
           resources: {cpu: 1.5, memory: 3Gi}
           env:
             - name: MARIMO_PASSWORD
               secretRef: marimo-password
             - name: MARIMO_NOTEBOOK_DIR
               value: /notebooks
             - name: MARIMO_ALLOW_ORIGINS
               value: https://de-tools.itd-data.dcp.nycnet
             - name: BUILD_ENGINE_SERVER   # postgres.py's server: see "Querying Postgres from marimo"
               secretRef: build-engine-server
             # ... what else notebooks should reach, e.g. the qa container's S3 vars
           volumeMounts:
             - volumeName: notebooks
               mountPath: /notebooks
       volumes:
         - name: notebooks
           storageType: AzureFile
           storageName: de-tools-notebooks
       scale:
         minReplicas: 1
         maxReplicas: 1
   ```

   ```bash
   az containerapp update --name de-tools --resource-group rg-azu-e2-dcp-de-nonprod \
     --yaml de-tools.yaml
   ```

   marimo listens only on localhost, so its probes can't reach it directly; it has none (the
   proxy's `/notebooks/health` reaches it, for a manual check). Keep `minReplicas: 1`: streamlit
   sessions and marimo kernels are in memory.

3. Afterwards, roll out a new image to all three containers in one revision: edit the three
   `image:` lines and `update --yaml` again. The publish run's one-line `update --image` command
   changes a single container (`--container-name`), and running it once per container makes
   three revisions, two of them with mixed images.

### Dagster

Dagster runs as two apps from the same image:

- **`de-dagster`** runs the webserver and daemon (`entrypoints/dagster.sh`) and imports no user
  code. With `DAGSTER_CODE_SERVER_HOST` set it loads `apps/dagster/workspace.grpc.yaml`, a single
  `grpc_server` entry whose host and port come from `DAGSTER_CODE_SERVER_HOST` and
  `DAGSTER_CODE_SERVER_PORT` (default 4000).
- **`de-dagster-runner`** runs `dagster code-server start` for one code location,
  `data-engineering` (`apps/dagster/definitions.py`), on port 4000. With
  the default run launcher, each run is a subprocess of this code server, so runs use this app's
  CPU, memory and disk, not the webserver's.

Without `DAGSTER_CODE_SERVER_HOST`, `dagster.sh` keeps loading `workspace.yaml` (the same location,
code server and runs in the same container), for running the image on its own.

Ingest (see `apps/dagster/SPEC.md`): one unpartitioned `ingest` job whose config is a single
field, `request` (dcpy's `IngestRequest` as JSON). Every dataset a template archives is an asset,
`ingest/<dataset>`, whose dynamic partitions are its archived versions. The `ingest_mirror`
sensor (running by default) reports archives Dagster didn't write, such as the bulk copy from
DigitalOcean, from the version catalog's rows first seen since its last tick (without the
catalog, a listing of 25 datasets per tick). Materialize `version_catalog` after a bulk copy, so
the catalog, then the sensor, see it. Schedules per ingest group (registered by `dcpy.gde.setup()`)
are stopped by default, until the ingest cutover. Everything runs in the runner's code server, so
it uses the runner's env.

Instance storage (runs, event logs, schedules) goes to Postgres when `DAGSTER_PG_URL` is set: both
entrypoints copy `apps/dagster/dagster.yaml` into `DAGSTER_HOME`. Without it, Dagster falls back to
SQLite on container disk, which every new revision wipes. Both apps need it: the run workers on the
runner write event logs to the same instance. `dagster.yaml` also caps concurrent runs at 2 (the
daemon queues the rest), and the cap only applies with Postgres storage.

Captured run logs (stdout/stderr: a build's shell commands, `print`) go to `dagster-compute-logs/`
in the builds bucket, uploaded every 30 s while a step runs, when `BUILDS_BUCKET` and
`AWS_S3_ENDPOINT` are set (`apps/dagster/dagster-compute-logs.yaml`, appended to the instance
config by the entrypoints). The runner captures them and `de-dagster` serves them, so both apps
need those two vars and the gateway keys. Unset, they stay on the runner's disk and the UI shows
none. The builds container's lifecycle rule expires them with the builds. `dcpy`'s loggers
(`python_logs` in `dagster.yaml`) go to each run's event log at INFO and up.

#### Version catalog

`catalog.versions` lists which versions of each asset exist, per store (`ingest` rows for now:
processed datasets in `recipes/ingest/datasets/`). Build planning and `ingest_mirror`
read it instead of listing the bucket, ingests write their archives through to it, and the
`version_catalog` asset (group `catalog`) sweeps the store into it daily at 06:00 New York
(`version_catalog_daily`, on by default). It's a cache: a missing row or an unreachable database
means a bucket listing, never a failure. See `dcpy.services.catalog` (the `dcpy-services` package):
any process with it installed and `DCPY_CATALOG_PG_URL` set writes ingests through, through
lifecycle's `DatasetsArchived` event, so GitHub Actions ingests on DigitalOcean (no catalog) don't.

It lives in its own database, `de_apps` (our app data, apart from Dagster's), in a `catalog`
schema, owned by its own role. Once, as the Entra admin group, connected to `postgres`:

```sql
CREATE ROLE de_apps LOGIN;
\password de_apps
GRANT de_apps TO "ITD-GDE-DE_DL (DCP)";
CREATE DATABASE de_apps OWNER de_apps;
```

Then, connected to `de_apps`:

```sql
CREATE SCHEMA catalog AUTHORIZATION de_apps;
```

Migrations create the `catalog` schema themselves when it's missing (the owner of the database
can), and keep everything there, `catalog.alembic_version` included: nothing goes in `public`,
which the owner of a new database can't write to on Azure. The schema step above is a fallback,
for a role without CREATE on the database. No superuser needed. Dagster applies them; see
[Database migrations](#database-migrations). The `version_catalog` and `destination_versions`
assets fail with "run app_db_schemas" while the schema is behind.

Set `DCPY_CATALOG_PG_URL` on `de-dagster-runner` (below). The QA app doesn't read the catalog yet,
so `de-tools` doesn't need it.

| App | Command | Ingress | Size | Replicas |
|---|---|---|---|---|
| `de-dagster` | `/app/data-engineering/apps/docker/entrypoints/dagster.sh` | HTTP, port 3000, external | ~1 CPU / 2 GiB | min 1, max 1 |
| `de-dagster-runner` | `/app/data-engineering/apps/docker/entrypoints/dagster-runner.sh` | TCP, port 4000, internal to the environment | 4 CPU / 8 GiB (Consumption memory is always 2 × CPU) | min 1, max 1 |

Env vars for `de-dagster`:

| Env var | Kind | Value |
|---|---|---|
| `DAGSTER_PG_URL` | secret (`secretref:`) | `postgresql://dagster:<pw>@psql-azu-e2-dcp-de-nonprod.postgres.database.azure.com:5432/dagster?sslmode=require` |
| `DAGSTER_CODE_SERVER_HOST` | plain | `de-dagster-runner` |
| `BUILDS_BUCKET`, `AWS_S3_ENDPOINT`, `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_DEFAULT_REGION` | as on `de-dagster-runner` | where the webserver reads captured run logs (above); without `BUILDS_BUCKET` and `AWS_S3_ENDPOINT` the UI shows none |
| `DAGSTER_CODE_SERVER_PORT` | plain, optional | `4000` (the runner's exposed TCP port) |

Env vars for `de-dagster-runner` (what ingest reads, plus `BUILD_ENGINE_SERVER` for builds):

| Env var | Kind | Value |
|---|---|---|
| `DAGSTER_PG_URL` | secret | same as `de-dagster` |
| `DCPY_CATALOG_PG_URL` | secret | `postgresql://de_apps:<pw>@psql-azu-e2-dcp-de-nonprod.postgres.database.azure.com:5432/de_apps?sslmode=require`: the version catalog (see above). Unset, planning and the archive sync list the bucket and `version_catalog` fails |
| `DCPY_CATALOG_STORES` | plain | `edm.recipes.datasets,do.edm.recipes.datasets`: the stores the `version_catalog` asset sweeps, so build planning answers inputs from both (including `source: do.edm.recipes.datasets`) from the catalog. Unset, it sweeps only the store ingest writes to (`edm.recipes.datasets`), and planning lists DigitalOcean for every `do.*` input: same lock file, slower |
| `AWS_S3_ENDPOINT` | plain, required | `https://de-blob-gateway.itd-data.dcp.nycnet` (with scheme); no default, an S3 call without it fails |
| `DCPY_S3_ENDPOINT_DENYLIST` | plain, optional | comma-separated hosts dcpy must never reach (subdomains included); `nyc3.digitaloceanspaces.com` at cutover. `do.edm.recipes.datasets` is exempt |
| `AWS_ACCESS_KEY_ID` | secret | gateway access key |
| `AWS_SECRET_ACCESS_KEY` | secret | gateway secret key |
| `AWS_DEFAULT_REGION` | plain | `us-east-1`; the signing region, should match the gateway's |
| `RECIPES_BUCKET` | plain | `recipes` (the default): ingest archives under `ingest/`, the inbox under `inbox/` |
| `PUBLISHING_BUCKET` | plain | `products`: drafts and published versions. Required, no default in lifecycle |
| `BUILDS_BUCKET` | plain | `builds`: builds and their plans, at the bucket's root. Unset, they go in `products/builds/`. The container has a lifecycle rule deleting blobs after 90 days |
| `PRIVATE_BUCKET` | plain | `recipes`: there's no private bucket on Azure (unset means the recipes bucket too) |
| `INBOX_ROOT_FOLDER` | plain, optional | defaults to `inbox`: `edm.private` reads `recipes/inbox/<id>/<version>/`, and `type: inbox` template sources read `recipes/inbox/<key>` |
| `RECIPES_BUCKET_ROOT_FOLDER` | plain, optional | defaults to `ingest`: ingest writes, and builds read, `recipes/ingest/datasets/` and `ingest/raw/` |
| `DCPY_INGEST_RAW_CONNECTOR`, `DCPY_INGEST_DATASETS_CONNECTOR`, `DCPY_*_CONNECTOR` | plain, optional | pick a registered connector per role; see `docs/dcpy/README.md` |
| `DCPY_SETUP` | plain, optional | `module.path:function` lifecycle runs on first use of a registry when nothing has set up; the image sets `dcpy.gde:setup` |
| `DCPY_SETUP_EXTRA` | plain, optional | `module.path:function` run after `dcpy.gde.setup()`, for a process's own registrations (the local stack's destinations); see `docs/dcpy/README.md` |
| `DO_S3_ACCESS_KEY_ID`, `DO_S3_SECRET_ACCESS_KEY` | secret, optional | DigitalOcean read keys for `do.edm.recipes.datasets`, `do.edm.recipes.raw_datasets` and `do.edm.private`; `DO_S3_ENDPOINT` defaults to `https://nyc3.digitaloceanspaces.com` |
| `DCPY_LIFECYCLE_DATA_DIR` | plain, optional | local scratch for runs. The runner's entrypoint defaults it to `/tmp/dcpy-lifecycle`; elsewhere `.lifecycle/` in the working directory |
| `DCPY_LIFECYCLE_RUNS_DIR` | plain, optional | runner default `/tmp/dcpy-lifecycle/runs`: each run's lifecycle data (plan, build, package, qa, ingest staging) goes in `<this>/<run id>`, which the `lifecycle_run_dirs` sensor deletes once the run is over, pass or fail; it also clears dirs left by a restarted container. A re-execution uses the dir of the run it re-executes. Unset, runs share `DCPY_LIFECYCLE_DATA_DIR` and nothing deletes it |
| `DCPY_LIFECYCLE_CACHE_DIR` | plain, optional | runner default `/tmp/dcpy-lifecycle/cache`: the datasets builds pull (`<id>/<version>/`, unzipped gdbs included), shared by runs. Set, or with `DCPY_LIFECYCLE_CACHE_MAX_GIB` set, it's pruned least recently used first before each load (`dcpy.lifecycle.input_cache`). Unset, it's `<data dir>/builds/load` (with a runs dir, the data dir the process started with) |
| `DCPY_LIFECYCLE_CACHE_MAX_GIB` | plain, optional | the input cache's cap, default 3 (set by the runner's entrypoint). Versions the build needs, or another build used or was downloading in the last `DCPY_LIFECYCLE_CACHE_IN_USE_SECONDS` (default 3600), are never deleted, and can hold it over the cap |
| `DAGSTER_RUN_DIR_KEEP_FAILED_SECONDS` | plain, optional | keep a failed or canceled run's dir this long (runner default 21600, 6 hours; 0 elsewhere), so it can be re-executed from the failed op; after it's deleted, launch the build again instead |
| `DAGSTER_SENSOR_INTERVAL_SECONDS` | plain, optional | every sensor's tick interval (default 60) |
| `DAGSTER_AUTO_DISTRIBUTE` | plain, optional | `1`: the `auto_distribute` sensor starts running (default stopped; the UI's start/stop wins) |
| `BUILD_ENGINE_SERVER` | secret | `postgresql://<user>:<pw>@<host>:5432`: the Postgres build engine, with no database, trailing slash or query (`dcpy.lifecycle.builds.build` splits it with a regex for dbt, and appends the database). dbt gets the password as written, so pick one that needs no URL-encoding. The role needs `CREATEDB` (the `postgres_schemas` asset creates missing build databases), and PostGIS must be allow-listed on the server (`azure.extensions`). Don't set `BUILD_ENGINE_DB` or `BUILD_ENGINE_SCHEMA`: the build job sets each build's database from `python/gde/dcpy/gde/postgres_schemas.yml`, where a product's build database is decided, and its schema from the build id |
| `DCPY_BUILD_SCHEMA_KEEP_DAYS` | plain, optional | default 14: the `postgres_schemas` asset drops a build's schema (and its `__tests`) this many days after the build started, unless the build backs an open draft (a draft of a version not yet published, by the `build_id` in its `build_metadata.json`). A build gone from the builds store (90 days) loses its schema regardless. The asset's `keep_days` config and `dcpy postgres-schemas sync --keep-days` override it. See `dcpy.gde.postgres_schemas` |
| `SOCRATA_USER`, `SOCRATA_PASSWORD` | secret, optional | Socrata sources work anonymously, rate-limited |
| `AXWAY_SFTP_USER`, `AXWAY_SFTP_PASSWORD` | secret | `axway` sources (DOF PLUTO inputs) |
| `SFTP_HOST`, `SFTP_USER`, `SFTP_PRIVATE_KEY_PATH` | secret | `ginger` SFTP sources; the key is a file path, so mount it |

All S3 access in dcpy (boto3, cloudpathlib, DuckDB, pyarrow) resolves its endpoint in
`dcpy.utils.s3.resolve_endpoint` and uses path-style URLs, which the Versity gateway requires. The
endpoint is checked when a client is made, not at import, so the apps start without secrets. Object
metadata goes through `dcpy.utils.s3_metadata`: names are written lowercase with underscores
(`date_created`, `commit`, `run_url`), since Azure rejects `date-created`, and read ignoring case and
`-` vs `_`, since Azure capitalizes them and older DigitalOcean archives use hyphens. Inbox files
(sent to us, uploaded by hand) are in `recipes/inbox/<key>`; ingest templates read them with a
`type: inbox` source, whose key is relative to the inbox, so no template names a bucket.
`dcp_developments` and `dcp_housing` download from the public DigitalOcean URL and keep doing so.

```bash
az containerapp create --name de-dagster-runner \
  --resource-group rg-azu-e2-dcp-de-nonprod --environment ace-azu-e2-dcp-de-nonprod \
  --image <acr>.azurecr.io/de-apps:latest \
  --command "/app/data-engineering/apps/docker/entrypoints/dagster-runner.sh" \
  --ingress internal --transport tcp --target-port 4000 --exposed-port 4000 \
  --cpu 4 --memory 8Gi --min-replicas 1 --max-replicas 1 \
  --secrets dagster-pg-url='postgresql://...' catalog-pg-url='postgresql://de_apps:...' \
    s3-key='...' s3-secret='...' \
  --env-vars DAGSTER_PG_URL=secretref:dagster-pg-url DCPY_CATALOG_PG_URL=secretref:catalog-pg-url \
    AWS_S3_ENDPOINT=https://de-blob-gateway.itd-data.dcp.nycnet AWS_DEFAULT_REGION=us-east-1 \
    AWS_ACCESS_KEY_ID=secretref:s3-key AWS_SECRET_ACCESS_KEY=secretref:s3-secret \
    RECIPES_BUCKET=recipes PUBLISHING_BUCKET=products BUILDS_BUCKET=builds PRIVATE_BUCKET=recipes \
    DCPY_CATALOG_STORES=edm.recipes.datasets,do.edm.recipes.datasets # etc.

# on an existing runner
az containerapp update --name de-dagster-runner --resource-group rg-azu-e2-dcp-de-nonprod \
  --set-env-vars DCPY_CATALOG_STORES=edm.recipes.datasets,do.edm.recipes.datasets

az containerapp update --name de-dagster --resource-group rg-azu-e2-dcp-de-nonprod \
  --set-env-vars DAGSTER_PG_URL=secretref:dagster-pg-url DAGSTER_CODE_SERVER_HOST=de-dagster-runner
```

Apps in one Container Apps environment reach each other by app name. With TCP ingress the client
connects to `<app>:<exposed port>`, so the webserver dials `de-dagster-runner:4000`. TCP ingress
needs an environment on a custom VNet, and `internal` keeps the port inside the environment. gRPC also runs over
HTTP/2 ingress (`--transport http2`), but Dagster's client speaks plaintext gRPC, which TCP passes
through untouched.

Things to know:

- Redeploying the runner (new image, any revision change) kills in-flight runs. Run monitoring is
  off, so they stay "Started" until cancelled by hand (enabling `run_monitoring` in `dagster.yaml`
  would mark them failed). Roll the runner between runs.
- Start order doesn't matter: until the runner answers, the webserver shows the location as
  failed to load. Reload it from Deployment > Code locations.
- The runner holds the code. A code change only needs a new runner revision; reload the location
  in the webserver if it doesn't refresh on its own.

#### Database migrations

Our apps' Postgres schemas (the version catalog's `catalog`, so far) are Alembic migration sets,
run by `dcpy.services.migrations` (see "Database migrations" in `docs/dcpy/README.md` for adding
one). Nothing runs them at container start: Dagster does, on the runner, which has each set's URL
(`DCPY_CATALOG_PG_URL`) and Alembic, installed through the `dcpy-services[migrations]` extra.
`de-tools` doesn't need Alembic. Each set's applied revision is tracked in
`<schema>.alembic_version`.

- **On deploy:** the `app_db_schemas_pending` sensor (group `app_db`, running by default) checks
  each set's revision against its head every tick and launches `app_db_schemas` (partitioned by
  set) for any behind. So a new runner revision with a new migration is migrated within a minute
  or so, no manual step. A set whose URL isn't set or whose database can't be reached is skipped,
  with the reason in the tick. If an upgrade fails, the sensor doesn't retry the same upgrade:
  fix it and materialize the partition by hand (Assets > `app_db_schemas` > the set).
- **By hand:** materialize `app_db_schemas` for the set, or from the runner,
  `python -m dcpy.services migrations upgrade --set catalog`. `migrations current` shows each
  set's revision and head.
- **Rolling back:** stop the `app_db_schemas_pending` sensor, then launch the
  `downgrade_app_schema` job (Launchpad; on no schedule or sensor) with config
  `{set: catalog, revision: "0001"}` (or `base`), while the running image still has the revisions
  to undo. Then deploy the earlier image, whose head is that revision, and start the sensor again.
  Started early, the sensor upgrades the set straight back. From a shell on the runner:
  `python -m dcpy.services migrations downgrade --set catalog --to 0001`.

An image older than the database (it doesn't know the database's revision) fails to upgrade; the
sensor reports the failed run and doesn't loop. Downgrade first, as above.

## Starting and stopping the apps

`scripts/de-apps-power.sh status|start|stop [--postgres]` starts or stops every `de-*` app in
`ace-azu-e2-dcp-de-nonprod`, in dependency order. Other teams' apps in the environment are left
alone. With `--postgres` it also stops or starts the Flexible Server. Azure restarts a stopped
server by itself after 7 days.

## Migrating data from DigitalOcean

Temporary: deleted after the cutover. The copy runs from Dagster (group `migration`), through a
manifest in Postgres; the engine underneath is `dcpy.gde.migrate_do_to_azure`, which also has a
CLI (`python -m dcpy.gde migrate-do-to-azure copy|root-set|show`) for runs from a laptop.

### What's copied

- **Products:** `<product>/publish/<version>/` only, for each product in
  `dcpy.gde.migrate_root_set.PRODUCTS`. No `build/`, `draft/`, `plan/`, `latest/`, nor anything
  outside the layout.
- **Recipe datasets:** the *root set* (`dcpy.gde.migrate_root_set`), not everything:
  - every dataset version a build used. Every build record on DigitalOcean counts: published
    versions, drafts and builds (`<product>/publish|draft|build/...`, and `builds/`), so
    in-flight releases (e.g. CSCL 26d) keep their inputs. Drafts and builds are only read, never
    copied. A record's inputs are its `build_metadata.json`'s `recipe.inputs.datasets`, or, when
    it names none, its `source_data_versions.csv`; only inputs from `edm.recipes.datasets`, the
    legacy `edm.recipes`, or no source.
  - the latest archived version of every dataset in `datasets/`, templated or not, by archive
    date: config.json's run timestamp, then date-created, then LastModified. LastModified only
    counts when no version of the dataset has a better date: DigitalOcean's October 2026
    rewrite made it newer than every real archive date.
  - the `raw/` folders those versions were ingested from (by the version in each raw
    config.json).
  - the `raw/` folders builds read straight from the raw store (`source:
    edm.recipes.raw_datasets`, CSCL's `dcp_cscl_gdb`): those a build record's
    `build_metadata.json` names, and those a current `products/*/recipe.yml` pins (directly or
    through `dataset_defaults`), so a pinned version is copied before any build uses it.
- **Private datasets:** all of `edm-private/datasets/`, to the inbox,
  `recipes/inbox/<id>/<version>/`, where `edm.private` reads on Azure. These folders have no
  config.json: a folder is complete when every source key is at the destination with its size.
  Planning fails if a private id is also a top-level inbox folder on DigitalOcean.
- **Inbox files** `type: inbox` templates read, from `edm-private/<key>` or
  `edm-recipes/inbox/<key>`, to `recipes/inbox/<key>`. FacDB's AIMS and facility-list templates'
  files are still at `edm-private/...` on DigitalOcean and are found there. ZAP's exports,
  `edm-private/db-zap/...`, land in `inbox/zap/...` (`INBOX_RENAMES`).

### Running it in Dagster

1. Materialize `migration_plan`. It lists DigitalOcean (reads only) and upserts one row per
   folder (or inbox file) into `do_azure_migration.items`, in the catalog's database
   (`DCPY_CATALOG_PG_URL`; it fails if unset), then registers a `migrated_recipes` partition
   per dataset id. Its metadata has the root set's size (build-used, of those not used by a
   published version, latest only), published versions with no traceable inputs (copied all
   the same), and totals by area and status. `python -m dcpy.gde migrate-do-to-azure root-set`
   prints the same numbers from a laptop. Re-planning is an upsert: new
   versions add pending rows, existing rows keep their status, and a row whose files changed
   at DigitalOcean goes back to pending.
2. Dry run a partition of `migrated_products` (one per product prefix) or `migrated_recipes`
   (one per dataset id): it logs the rows it would copy and records no materialization.
3. Copy: from the asset's launchpad (per partition, or a backfill of several), with
   `execute: true`; `workers` (objects copied at once) defaults to 4.

   ```yaml
   ops:
     migrated_recipes:
       config: {execute: true}
   ```

   Both copy assets are in the `migration` pool, which `dagster.yaml` limits to one run at a
   time: a backfill's runs queue. Every run, with its copy buffers (workers x 5 x 16 MB), lives on
   the runner, and one that runs it out of memory restarts it, killing every run on it.

   Each row is marked `copied` as its folder finishes (or `failed`, with the error). A folder
   already complete at the destination is marked copied without copying. A partition
   materializes when all its rows finished; any failure fails the run. Re-running the partition
   copies only what's still pending or failed; the marker logic below is the safety net for an
   interrupted run.
4. `verify: true` checks copied rows' stamped source ETags against DigitalOcean's and marks
   them `verified`.

Progress: `python -m dcpy.gde migrate-do-to-azure show [--key <partition>]`, or a query on
`do_azure_migration.items`. DigitalOcean is `DO_S3_ENDPOINT` / `DO_S3_ACCESS_KEY_ID` /
`DO_S3_SECRET_ACCESS_KEY` (as for `do.edm.recipes.datasets`), Azure the runner's own gateway.
No schedule or sensor runs these. Afterwards, materialize `version_catalog`.

### The layout

| DigitalOcean | Azure | `--area` |
|---|---|---|
| `edm-recipes/datasets/<id>/<version>/` | `recipes/ingest/datasets/<id>/<version>/` | `datasets` |
| `edm-recipes/raw/<id>/<timestamp>/` | `recipes/ingest/raw/<id>/<timestamp>/` | `raw` |
| `edm-private/datasets/<id>/<version>/` | `recipes/inbox/<id>/<version>/` | `private` |
| `edm-private/<key>`, for keys an inbox template reads | `recipes/inbox/<key>` (`db-zap/` becomes `zap/`) | `inbox` |
| `edm-recipes/inbox/<key>`, for keys an inbox template reads | `recipes/inbox/<key>` | `recipes_inbox` |
| `edm-publishing/db-<product>/publish/<version>/...` | `products/<product>/<version>/published/build/...` | `publishing` |
| `edm-publishing/db-<product>/draft/<version>/<revision>/...` | `products/<product>/<version>/draft/<revision>/build/...` | `publishing` |
| `edm-publishing/<product>/build/...`, `.../plan/...` | not copied (disposable) | `publishing` |
| any other `edm-publishing/<folder>/<key>` | `products/<folder>/<key>`, with a `db-` folder renamed (`db-gru-qaqc` to `gru-qaqc`) | `publishing` |

The destination buckets are `RECIPES_BUCKET` and `PUBLISHING_BUCKET` (`recipes` and `products`
unset; the CLI's `--dest-*-bucket`, `AZ_RECIPES_BUCKET`, `AZ_PUBLISHING_BUCKET`). The sources keep
DigitalOcean's names: `DO_RECIPES_BUCKET`, `DO_PRIVATE_BUCKET`, `DO_PUBLISHING_BUCKET`, defaulting
to `edm-recipes`, `edm-private`, `edm-publishing`.

`ingest` comes from `AZ_RECIPES_BUCKET_ROOT_FOLDER` / `RECIPES_BUCKET_ROOT_FOLDER`, defaulting to
that value; `inbox/` is fixed. The mapping is `mapping()` in the script;
publishing keys are classified first (`publishing_key`), then the publish and draft ones are
mapped by `dcpy.lifecycle.stores.models.migrate_digitalocean_key`, so a key the layout doesn't
know is copied unchanged, never an error. The dry run lists those, by their first two folders
with counts and bytes, under "Publishing outside the layout": check them before `--execute`. Inbox
files are matched against the templates' `key`s; a dry run lists the files under those prefixes
that no template reads, and `--include-unmatched-inbox` copies them too.

Selection: `--area` (repeatable, default all), `--dataset` (repeatable id or glob; the template id
for inbox areas, the product for publishing) or `--datasets-file` (one per line), and
`--versions-since YYYYMMDD` (version folders with an object DigitalOcean last modified on or
after that day).

No `latest/` folder is copied, in any area: not `<id>/latest/` in datasets and private, not
`<product>/publish/latest/` or `<product>/draft/latest/` in publishing, not one under an inbox key.
Azure has no pointer folders; latest is computed from archive dates and builds resolve `freshest`
(see "Latest and freshest" in `docs/dcpy/README.md`).

What the copy does:
- Dry run unless `--execute`. The dry run prints counts and bytes per area and dataset, sample key
  mappings, and how long the copy takes at a few rates.
- Version folders are copied as a unit, with a marker file copied last, after every other file
  in the folder: `config.json` for `<id>/<version>/` in datasets, raw and private; for publishing's
  `<product>/publish/<version>/` and `<product>/draft/<version>/<revision>/` (DigitalOcean's names),
  `build_metadata.json`, else `version.txt`, else the folder's last key. A marker at the
  destination means a complete folder, which is skipped whole. An interrupted folder has no
  marker, and the next run resumes it file by file (same size is present). That's also why the
  version catalog can treat a `config.json` as a complete version.
- Everything else is compared object by object. In inbox, recipes_inbox and publishing's other
  files (those outside the layout), present means same size and the destination's
  stamped `source_etag` is DigitalOcean's ETag (a HEAD each). A stamped ETag that's different
  means DigitalOcean changed the file since it was copied: it's copied again. No stamp means it
  was written some other way: a conflict. Library-era version folders with no `config.json`
  compare by size, as before. Conflicts are reported, and left alone unless `--overwrite`.
- Metadata names are rewritten for Azure (`date-created` to `date_created`, `run-url` to
  `run_url`). An object without `date_created` gets the DO LastModified, so archive dates are kept.
  Content-Type is kept, ACLs aren't. Each copy carries `source_etag`, the DO ETag, which
  `--verify` checks.
- Objects stream through; nothing is held whole in memory. Objects over `--part-size-mb` (16) go
  up multipart, 16 MB per part, well inside the gateway's 240 s ingress timeout. `--workers` (8)
  objects at once, `--threads-per-file` (4) parts at once each. Memory is roughly
  workers x (threads + 1) x part size, about 0.6 GB at the defaults.

### On the day

1. In the portal, on storage account `dcpdenonprodblob` > Networking: public network access
   "Enabled from selected virtual networks and IP addresses", and add the machine's public IP
   under Firewall. Leave "Allow Blob anonymous access" off.
2. Env, from a CityNet machine. DCPY_S3_ENDPOINT_DENYLIST must not include DigitalOcean; the script
   refuses to start if it does.

   ```bash
   export AWS_S3_ENDPOINT=https://nyc3.digitaloceanspaces.com   # DigitalOcean, the source
   export AWS_ACCESS_KEY_ID=... AWS_SECRET_ACCESS_KEY=...
   export AZ_S3_ENDPOINT=https://de-blob-gateway.itd-data.dcp.nycnet
   export AZ_S3_ACCESS_KEY_ID=... AZ_S3_SECRET_ACCESS_KEY=...   # the gateway's keys
   export AZ_S3_CA_BUNDLE=/path/to/bundle.pem   # only if the city CA isn't trusted already
   unset DCPY_S3_ENDPOINT_DENYLIST
   ```

   The gateway's certificate is from a city CA. A city laptop's OS may trust it while Python
   doesn't: if the dry run fails with `CERTIFICATE_VERIFY_FAILED`, export the city root CA, append
   it to a copy of certifi's bundle (`python -c "import certifi; print(certifi.where())"`), and
   point `AZ_S3_CA_BUNDLE` at that copy. It's only used for the gateway.
3. Dry run, then execute the same selection:

   ```bash
   python -m dcpy.gde migrate-do-to-azure copy -a datasets -a private -a inbox -a recipes_inbox \
     --datasets-file ids.txt
   python -m dcpy.gde migrate-do-to-azure copy -a datasets -a private -a inbox -a recipes_inbox \
     --datasets-file ids.txt --execute 2>&1 | tee migrate.log
   ```

   Progress (objects, bytes, rate, time left) is logged every 30 s. Failed objects are listed at
   the end and the exit code is 1; rerun the same command to retry them.
4. Duration: about 500 GB. At 25 MB/s that's about 6 hours, at 50 MB/s about 3. The machine's
   link is the limit; check the rate in the first few minutes and raise `--workers` if it's low
   and the link isn't saturated. Run it in `tmux` or `screen`, or somewhere the laptop won't sleep.
5. Verify: rerun the dry run with `--verify`. Expect `copy 0` for every area, no conflicts, and no
   `unverified` (objects at the destination this script didn't copy). Then spot-check from the
   runner, e.g. `recipes.get_all_versions("<id>")` and `recipes.get_archive_date(...)` from
   `dcpy.lifecycle.stores.recipes`, and build a recipe that reads a copied dataset.
6. Revert step 1: public network access back to "Disabled", and remove the IP rule.

Writing straight to Blob with the account key (`azure-storage-blob`, no gateway) would avoid the
gateway's ingress timeout and the city CA, but needs that package and different code; the script
doesn't do it.

### Rerunning to stay current

While GHA keeps ingesting on DigitalOcean and Azure ingests on its own, rerun the same command to
copy what's new. A rerun costs a listing of the selected DigitalOcean folders, then per dataset
either one catalog query or a destination listing, and one HEAD per version folder already there.

```bash
python -m dcpy.gde migrate-do-to-azure copy -a datasets -a raw -a private -a inbox -a recipes_inbox \
  --datasets-file ids.txt                        # dry run: read the summary
python -m dcpy.gde migrate-do-to-azure copy ... --execute 2>&1 | tee -a migrate.log
```

Then materialize `version_catalog` in Dagster (group `catalog`), so the catalog, and then
the `ingest_mirror` sensor, see the new data. The script never writes to the catalog.
`--versions-since YYYYMMDD` (the last run's date, minus a day) still lists DigitalOcean in full
but leaves older folders out of the plan, which saves their HEADs.

**Where presence comes from.** With `DCPY_CATALOG_PG_URL` set and answering (10 s connect
timeout), the datasets area takes the versions present on Azure from the catalog's
rows whose `location` is under `s3://<dest bucket>/<root folder>/datasets/` (DigitalOcean's rows
share the store name, not the location). Folders the catalog doesn't have are found by listing,
so a stale catalog costs listings, not correctness. Unset or unreachable, as from a CityNet laptop
that can't reach the VNet Postgres, it lists the destination. The plan is the same either way;
the summary's first line says which was used. Raw, inbox and publishing always list.

Each folder the catalog or the listing says is present gets one HEAD of its marker, to confirm a
catalog row and to catch version conflicts. `--trust-catalog` skips it for folders the catalog
lists: faster, but a stale row or a conflict goes unnoticed. Leave it off unless the HEADs are
the slow part.

**Conflict policy.**
- A version folder at both ends whose `config.json` differs, say `26d` ingested on Azure and
  archived on DigitalOcean by GHA, is a conflict: reported, never overwritten, `--overwrite`
  included. Sort it out by hand. "Differs" is the stamped `source_etag` against DigitalOcean's
  ETag, or, with no stamp (Azure wrote it), the two `config.json`s' bytes: same size proves
  little, since two runs' configs differ only in timestamps.
- Folders copied by older runs of this script weren't written marker-last. Rerun once with
  `--verify`: it HEADs every present object and recopies any that are missing.

**The summary.** Per area: object counts (`copy`, `present`, `conflict`, `unverified`, with
bytes), then `folders: N present (skipped), N to copy, N conflict`. Then publishing's
`build/` and `plan/` objects left out, the publishing prefixes outside the layout (copied
unchanged), the version conflicts, object conflicts, and the total bytes to copy. After `--execute`: how many folders
were completed (marker written); any left are finished by the next run.

To try it locally, run the `apps/stack/` stack, create `do-recipes` etc. in the local gateway
as a stand-in for DO, and pass `--source-recipes-bucket do-recipes` (and the private and publishing
ones), with `AWS_S3_ENDPOINT` and `AZ_S3_ENDPOINT` both the gateway under two different hostnames.
Tests: `pytest python/gde/test/test_migrate_*.py`, and `apps/stack/tests/test_migration.py`.

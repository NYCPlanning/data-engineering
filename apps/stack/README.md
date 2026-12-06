# The stack

A docker compose copy of the Azure Dagster deployment (see `apps/docker/README.md`), with Azurite
standing in for the storage account, plus what the integration tests need: PostGIS, an SFTP server
and seed data. CI runs the same stack (see [Tests](#tests)).

## Run it and watch a job

Needs Docker with about 2 GB free for containers (the stack sits around 1.2 GB) and the
`de-apps:local` image (`apps/stack/build-image.sh`, see [Build the image](#build-the-image)).

```bash
docker compose -f apps/stack/docker-compose.yml up -d --wait     # about a minute
```

Open http://127.0.0.1:3000. Then launch an ingest that runs entirely inside the stack: its source
file is in the seed (`edm-recipes/inbox/qa_app/inbox/bpl_libraries_inbox_test/20261201/`).

```bash
python apps/stack/launch_ingest.py bpl_libraries_inbox_test --version 20261201
```

It prints the run's URL; open it to watch the steps and logs (about 30 seconds), or find it under
Runs. The asset is `ingest_bpl_libraries_inbox_test`. The result is in `edm-recipes/ingest/datasets/bpl_libraries_inbox_test/20261201/` (see
[Check what landed](#archives-dagster-didnt-write)) and in the catalog.

Stop it with `docker compose -f apps/stack/docker-compose.yml down -v` (`-v` drops the data).

## Build template_db in the stack

```bash
apps/stack/template_build.sh       # up --wait, then the build and its end-to-end tests
```

One command: it brings the stack up, then runs template_db's build in the runner (plan, load,
transform, export, upload; `template_build_in_runner.sh`) and `products/template`'s end-to-end
tests against it. Inputs come from the seed (see [Seed data](#seed-data)), the build engine is the
`de_build` database (schema `db_template`), and the build lands in
`edm-publishing/builds/db-template/<build id>/`. It takes about three minutes from a cold `up` (Apple silicon, emulated) and prints each step's
log as it goes. `TEMPLATE_PLAN_ARGS` replaces the plan's arguments (default `recipe`). This is what
CI runs for template (`template_test.yml`, `template_build.yml`, through `stack_test.yml`), so
template never touches DigitalOcean, Azure storage or a real build database.

To look at the result:

```bash
docker compose -f apps/stack/docker-compose.yml exec postgres psql -U de_build -d de_build \
  -c "select borough, places_count from db_template.templatedb_boroughs"
```

and list `edm-publishing/builds/db-template/` as in [Check what landed](#archives-dagster-didnt-write).

## Services

| Service | Azure counterpart | Notes |
|---|---|---|
| `de-dagster` | `de-dagster` app | `entrypoints/dagster.sh` (webserver + daemon), loads code over gRPC from `de-dagster-runner`; http://127.0.0.1:3000 |
| `de-dagster-runner` | `de-dagster-runner` app | `entrypoints/dagster-runner.sh`, code server on 4000; runs execute here |
| `de-blob-gateway` | `de-blob-gateway` app | `versity/versitygw:v1.10.0`, Azure backend; host port 127.0.0.1:17070 |
| `azurite` | storage account (flat, no HNS) | HTTPS with a self-signed cert from `certs`; host port 127.0.0.1:10000 |
| `postgres` | Dagster's Postgres flexible server | PostGIS 3.6 on Postgres 18; host port 127.0.0.1:15432; databases `dagster`, `de_apps` (catalog), `de_build` (build engine) |
| `sftp-server` | an SFTP destination | `atmoz/sftp`, user `dedev`, writable `upload/`; keys in `.devcontainer/sftp/` |
| `db-init` | - | one-shot: creates the `de_apps` and `de_build` roles and databases if missing (see `postgres-init/`) |
| `stack-init` | - | one-shot: creates the buckets, loads `seed/seed.zip` (`seed/seed.py`), applies the catalog's migrations |

Both Dagster services run the `de-apps:local` image (or `DE_APPS_IMAGE`) with this repo mounted over
`/app/data-engineering`. The dcpy installs are editable and point there, so a code change only
needs `docker compose restart de-dagster-runner`. Rebuild the image only when dependencies change.

The runner's `DCPY_CONFIG` is `gde.yml`, `gde_do.yml` and `dcpy_stack.yml`, which registers two
destinations from existing connector classes: `stack.blob` (`S3Connector`, bucket
`stack-destination` behind the gateway) and `stack.sftp` (`SFTPConnector`, the `sftp-server`).
`dcpy doctor` should pass on the runner:

```bash
docker compose -f apps/stack/docker-compose.yml exec de-dagster-runner dcpy doctor --network
```

All S3 traffic from the runner goes to `http://de-blob-gateway:7070` with the local keys
`local` / `local-secret`. Nothing in the stack has DigitalOcean or Azure credentials.
`DCPY_S3_ENDPOINT_DENYLIST=nyc3.digitaloceanspaces.com` makes dcpy refuse DigitalOcean outright.

The runner uses the defaults, as on Azure: ingest archives land in `edm-recipes/ingest/datasets/`
and `edm-recipes/ingest/raw/`, and `edm.private` uses `edm-recipes/ingest/datasets/` too.
`INBOX_ROOT_FOLDER=inbox`: a template whose source says `bucket: edm-private` reads
`edm-recipes/inbox/<key>`.

`do.edm.recipes.datasets` (DigitalOcean's edm-recipes, read-only) points at the gateway too
(`DO_S3_*`), so it reads `edm-recipes/datasets/` at the bucket root, DigitalOcean's layout. The
seed puts one dataset there, `stack_do_seed`, for a recipe input with
`source: do.edm.recipes.datasets` (see `tests/test_stack.py`).

## Seed data

`seed/seed.zip` is loaded into the buckets on every `up`. Each member is `<bucket>/<key>`. It's
maintained by hand and kept small (about 70 KB): one or two rows of each file the tests read.

template_db's inputs are in `edm-recipes/ingest/datasets/<id>/<version>/`, at the versions
`products/template/recipe.yml` asks for, with `latest/` for the unpinned ones. Each is one or two
real rows of the archive on DigitalOcean with that archive's own `config.json`: nypl_libraries and
bpl_libraries 20240105 are library-era pg_dumps (`.sql`), the rest ingest parquet, and
dcp_boroboundaries_wi is one borough, simplified. The builds -> distribute test builds from these
too.

To change it:

```bash
cd "$(mktemp -d)" && unzip -q ~/path/to/repo/apps/stack/seed/seed.zip
# add or edit files under edm-recipes/..., then
rm -f seed.zip && zip -qrX seed.zip edm-recipes && cp seed.zip ~/path/to/repo/apps/stack/seed/
docker compose -f apps/stack/docker-compose.yml up -d --wait     # reloads it
```

## Tests

```bash
apps/stack/test.sh          # up --wait, then pytest apps/stack/tests; extra args go to pytest
```

The tests run on the host with nothing but pytest, and drive the stack through
`docker compose exec`: the `dagster` and `dcpy` CLIs in the runner. Checks read files (buckets
through the gateway, the SFTP server's disk) or tables (Postgres), never dcpy's Python API. Each
test clears the destinations it writes to first (`clear_blob`, `clear_sftp` in
`tests/conftest.py`), so tests don't depend on each other. The daemon runs, and sensors tick every
few seconds (`DAGSTER_INGEST_ARCHIVE_SYNC_INTERVAL_SECONDS=5`). `test_stack.py` checks the stack
itself; module tests (ingest, builds -> distribute) go in their own files.

To test an image as built, without the repo mounted (what CI does on main):

```bash
STACK_COMPOSE_OVERLAYS=docker-compose.image.yml DE_APPS_IMAGE=<image> apps/stack/test.sh
```

## Build the image

```bash
apps/stack/build-image.sh          # tags de-apps:local
```

This builds `apps/docker/Dockerfile` from a copy of the git-tracked and unignored files, so stray
untracked directories (an old `python/library/`, say) don't end up in the `python/*/` glob. The
image is linux/amd64 (the geosupport base) and runs under emulation on Apple silicon. A cold build
takes around 10 minutes.

## More

The webserver can come up before the runner; it shows the `data-engineering` location as failed
until the runner answers, then reloads it on its own.

Launch an ingest (for a template with a dynamic partitions def, registers the version in
`ingest_<template>` first; then launches `ingest_<template>` with `push: true`, `latest: true` and
waits for the run):

```bash
python apps/stack/launch_ingest.py bpl_libraries                 # version defaults to today
python apps/stack/launch_ingest.py bpl_libraries --version 20261124 --no-latest
python apps/stack/launch_ingest.py dcp_ct2020 --version 26c      # a static quarterly key
```

Templates with `version_schedule: geosupport_quarterly` share static keys (`15a` through next
year's `d`, lowercase, as Bytes names its files), so their version must be one of them.

### Archives Dagster didn't write

The `ingest_archive_sync` sensor (stopped by default; start it under Automation) reports archives
in `edm-recipes/ingest/datasets/` that an ingest asset has no materialization for, with
`source: archive_sync` in the metadata. The runner has the version catalog, so each tick checks
every template from one catalog query: materialize `version_catalog` after uploading an archive by
hand. (Without `DCPY_CATALOG_PG_URL`, each tick lists the store for the next 25, round-robin.) To
try it, upload a fake archive for a template Dagster never ran:

```bash
python -c "
import boto3
s3 = boto3.client('s3', endpoint_url='http://127.0.0.1:17070', region_name='us-east-1',
                  aws_access_key_id='local', aws_secret_access_key='local-secret')
for name in ['dcp_nta2020.parquet', 'config.json']:
    s3.put_object(Bucket='edm-recipes', Key=f'ingest/datasets/dcp_nta2020/26b/{name}', Body=b'{}')
"
```

A version counts once its `config.json` is there. `latest` and `<version>_library` aren't
versions, and a quarterly template's archive that isn't a key (`26B`, say) is logged and skipped.

A tick that only reports materializations still shows as skipped ("empty result"): it started no
runs. Its log is written on the runner (`$DAGSTER_HOME/storage/__repository__/ingest_archive_sync/`),
since the sensor is evaluated in the code server.

Check what landed, through the gateway:

```bash
python -c "
import boto3
s3 = boto3.client('s3', endpoint_url='http://127.0.0.1:17070', region_name='us-east-1',
                  aws_access_key_id='local', aws_secret_access_key='local-secret')
for o in s3.list_objects_v2(Bucket='edm-recipes', Prefix='ingest/datasets/bpl_libraries/')['Contents']:
    print(o['Key'])
"
```

or in Azurite directly (the cert lives in the `certs` volume):

```bash
docker compose -f apps/stack/docker-compose.yml exec -T azurite cat /certs/azurite.pem > /tmp/azurite.pem
python -c "
from azure.storage.blob import BlobServiceClient
svc = BlobServiceClient(
    'https://127.0.0.1:10000/devstoreaccount1', connection_verify='/tmp/azurite.pem',
    credential={'account_name': 'devstoreaccount1', 'account_key': 'Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw=='})
for b in svc.get_container_client('edm-recipes').list_blobs():
    print(b.name)
"
```

### Version catalog

The runner's `DCPY_CATALOG_PG_URL` points at the `de_apps` database (role and password
`de_apps`), created by `postgres-init/01-de-apps.sql`: at first init, and by `db-init` on every
`up`, so an older volume gets it too. As on Azure, `public` there isn't writable by the owner.
Materialize `version_catalog` (group `catalog`) to fill it from `edm-recipes/ingest/datasets/`;
ingest runs add their own archives as they go. To look:

```bash
docker compose -f apps/stack/docker-compose.yml exec postgres psql -U de_apps -d de_apps \
  -c "select key, version, is_latest, file_types, archived_at from catalog.versions order by 1, 2"
docker compose -f apps/stack/docker-compose.yml exec de-dagster-runner \
  python -m dcpy.services catalog show --key dcp_ct2020
```

Dagster's runs and event logs are in Postgres:

```bash
docker compose -f apps/stack/docker-compose.yml exec postgres psql -U dagster -d dagster
```

## Stop

```bash
docker compose -f apps/stack/docker-compose.yml down       # keeps volumes
docker compose -f apps/stack/docker-compose.yml down -v    # drops Postgres, Azurite, certs
```

## Gotchas this setup handles

- Azurite serves HTTPS. versitygw signs copy-source SAS URLs as https-only, so over plain HTTP its
  CopyObject quietly falls back to streaming through the gateway.
- `NODE_EXTRA_CA_CERTS` on Azurite (it fetches copy sources from itself) and `SSL_CERT_FILE` on
  the gateway (Go reads its trusted roots from there) both point at the self-signed cert.
- `AZ_COPY_SAS_VERSION: "2025-11-05"`: Azurite lags the SAS version the gateway's SDK signs with.
- Azurite runs with `--skipApiVersionCheck --loose`.
- Runner scratch goes to `/tmp/dcpy-lifecycle` (`DCPY_LIFECYCLE_DATA_DIR`), not into the mounted
  repo. On Azure it's left unset and lands inside the image. Each ingest run deletes its own staging dir when it
  ends; set `DCPY_KEEP_STAGING: "true"` on the runner to keep them.

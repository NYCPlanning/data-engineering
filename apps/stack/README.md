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
files are in the seed (`recipes/inbox/qa_app/inbox/bpl_libraries_inbox_test/<version>/`, for
20261201, 20261202 and 20261203).

```bash
python apps/stack/launch_ingest.py bpl_libraries_inbox_test --version 20261201
```

It launches the `ingest` job with the request `{"template": ..., "version": ..., "push": true}`
(the job's config is that one field, `request`: `dcpy lifecycle launch schema ingest`), prints the
run's URL and waits (about 30 seconds). The archive lands in
`recipes/ingest/datasets/bpl_libraries_inbox_test/20261201/` (see
[Check what landed](#archives-dagster-didnt-write)) and in the catalog, and the run reports it as
partition `20261201` of the asset `ingest/bpl_libraries_inbox_test` (Assets, group `ingest`).
Its child, `ingest/bpl_libraries_inbox_test_child` (group `ingest_dependents`), is ingested at
the same version next, by the `ingest_automation` sensor.
Launch the same version again and dcpy exits before downloading: the run succeeds and reports
nothing. `--source-version` sets the template's `{{ version }}` when the source names the version
differently from ours (`--version 26d --source-version 2026d`); `--overwrite`, `--no-push` as in
dcpy's CLI. In the UI, Launchpad on the `ingest` job takes the same config:

```yaml
ops:
  run_ingest:
    config:
      request: {template: bpl_libraries_inbox_test, version: "20261202", push: true}
```

Stop it with `docker compose -f apps/stack/docker-compose.yml down -v` (`-v` drops the data).

## Build template in the stack

```bash
apps/stack/template_build.sh       # up --wait, then the build and its end-to-end tests
```

One command: it brings the stack up, then runs template's build in the runner (plan, load,
transform, export, upload; `template_build_in_runner.sh`) and `products/template`'s end-to-end
tests against it. Inputs come from the seed (see [Seed data](#seed-data)), the build engine is the
`template` database (schema `db_template`; template's build database in
`python/gde/dcpy/gde/postgres_schemas.yml`), and the build lands in
`builds/template/<build id>/` (the `builds` bucket). It takes about three minutes from a cold `up` (Apple silicon, emulated) and prints each step's
log as it goes. `TEMPLATE_PLAN_ARGS` replaces the plan's arguments (default `recipe`). This is what
CI runs for template (`template_test.yml`, `template_build.yml`, through `stack_test.yml`), so
template never touches DigitalOcean, Azure storage or a real build database.

To look at the result:

```bash
docker compose -f apps/stack/docker-compose.yml exec postgres psql -U de_build -d template \
  -c "select borough, places_count from db_template.templatedb_boroughs"
```

and list `template/` in the `builds` bucket as in [Check what landed](#archives-dagster-didnt-write).

## Build, promote, approve, publish and distribute template through Dagster

With the stack up, launch template's `build` job (one op per stage: plan, load, transform,
package, qa, each pushing its output to the builds bucket) and watch it in the UI:

```bash
python apps/stack/launch.py build '{"product": "template"}'
```

It prints the run's URL and waits (a few minutes; dbt runs in `transform`). The build lands in
`builds/template/<build id>/build/` (bucket `builds`) and shows as partition `<build id>` of
`template/builds` (Assets, group `product_template`); the build engine is the `template` database (the
build job sets `BUILD_ENGINE_DB` from `python/gde/dcpy/gde/postgres_schemas.yml`), schema
`template_<build id>`. Its `build_metadata.json` has every
dbt node's status and timing (`dbt_nodes`). If an op fails, re-execute from it in the UI.

Then promote the build to a draft, approve the draft, and let the `approved_drafts` sensor
publish it:

```bash
python apps/stack/launch.py promote '{"product": "template", "build_id": "<build id>"}'
docker compose -f apps/stack/docker-compose.yml exec de-dagster-runner \
  python -m dcpy.gde lifecycle approvals approve template 24Q3 1 --approver me
```

Promote writes `products/template/24Q3/draft/1/` (partition `24Q3/1` of
`template/drafts`), then requests the draft's review: the stack's stand-in for the GitHub QA
issue is `stack-destination/reviews/template/24Q3/1.json`. The approval is a marker object in the stack's blob storage
(`stack-destination/approvals/template/24Q3/1.json`; the stack's stand-in for the label on the
draft's GitHub QA issue, `dcpy lifecycle approvals list` lists them). Within a few seconds the
sensor launches a `publish` run (Runs, tag `approver`), which writes
`products/template/24Q3/published/` with the approval in its `build_metadata.json`, and
reports partition `24Q3` of `template/published`. Published versions are immutable: approve a
newer draft (promote another build, as draft 2) and the sensor publishes it as the patch
`24Q3.1`, its `build_metadata.json` naming draft 2, its build and the approval
(`tests/test_builds.py::test_an_approved_newer_draft_publishes_a_patch`). To publish 24Q3 itself
again, clear `template/24Q3/` first, as the tests do.

Publish copies the build's packages with the rest, into
`products/template/24Q3/published/package/{dataset}/`, and reports each as partition `24Q3` of
its dataset's package asset (`template/template.package`, `template/template_by_borough.package`,
..., group `product_template_distribution`). Nothing is packaged after publish: `package_datasets`
is for products packaged from BYTES, and refuses a dataset the version was published with.

Within a few seconds of the publish, the `auto_distribute` sensor (running in the stack;
`DAGSTER_AUTO_DISTRIBUTE`) launches a `distribute` run (Runs, run key `distribute:template/24Q3/template`) to template's
destinations without `auto: false`, the stack's two: `stack_blob` and `stack_sftp`. To push
again, launch it by hand:

```bash
python apps/stack/launch.py distribute '{"product": "template", "version": "24Q3",
  "destination_ids": ["stack_blob", "stack_sftp"]}'
```

Files land in `stack-destination/template/24Q3/template/` and on the SFTP server under
`upload/template/24Q3/`, each push leaves a distribution receipt in
`products/template/24Q3/distribution/receipts/template.<destination>/`, and each is reported as partition
`24Q3` of `template/template.stack_blob` and `template/template.stack_sftp`, the receipt in its
metadata. Each job's config is one field, `request`, dcpy's launch request
(`dcpy lifecycle launch schema build`); Launchpad takes the same, e.g. for `build`:

```yaml
ops:
  build_request:
    config:
      request: {product: template}
```

`tests/test_builds.py` runs all of this. The `builds_mirror` sensor reports builds, drafts,
published versions, packages and distribution receipts written outside Dagster (a dcpy CLI build, a copy), and the
`published_grid` job (schedule `published_grid_daily`) adds each product's grid (from its first
published version through today's, plus its cadence's `ahead`) as partitions of
`<product>/published`; `tests/test_grid.py` runs it.

A build from an earlier build (its folder packaged and QA'd again, no plan, load or transform)
adds `from_build: <build id>` to the request; `tests/test_build_from_build.py` runs one.

## Launch from de-tools

The stack runs de-tools (`apps/qa`) at http://127.0.0.1:8501, pointed at the stack's Dagster and
gateway. The QA app is at `/`; launching runs is at http://127.0.0.1:8501/lifecycle, with a page
per job at `/lifecycle-<job>` (ingest, build, promote, publish, distribute) in its sidebar.
Ingest, build, publish and distribute are forms generated from dcpy's launch request
(`dcpy lifecycle launch schema <job>`), with dropdowns from `dcpy lifecycle launch choices`
(build, promote and publish offer only products with a folder under `products/`). On the build
page pick product `template` and Launch: the page links to the run and disables the button while
it's queued or running, for anyone who opens the page with the same request. Promote to Draft
lists a product's latest builds, newest first; a build already promoted shows its draft (each
draft's build_metadata records its `build_id`), the others get Promote: describe the draft
revision (sent as a slug, shown as you type) and Submit. Publish lists the drafts with their
build, QA approval and whether they're published; Publish on an unpublished one is a manual
override of the approval sensor. Ingest archives unless Dry run is checked, and offers the
template's modes when it has any. Distribute takes its filters from the product's metadata, shows
which destinations they resolve to, and requires a version: the product's published versions in
the publishing store (what the mirror reports as Dagster's published partitions), newest first. Each page
lists its job's recent runs for the product (or template), a running one with its current step.

Every launcher goes through `dcpy.lifecycle.launch` and the run backend `dcpy.gde.setup()`
registers, the Dagster GraphQL client `dcpy.gde.dagster` (it reads `DAGSTER_URL` and
`DAGSTER_PUBLIC_URL`): the page, `launch.py`, `launch_ingest.py` and
`dcpy lifecycle launch run <job> '<request>'`. Lifecycle's launch helper
tags each run with its `product` or `template` (one run at a time per value, `dagster.yaml`) and
a hash of the request, `request_hash`; launching a request identical to a queued or running run
returns that run. `launch.py` and `launch_ingest.py` need the repo's venv.

`tests/test_de_tools.py` drives the page headless (Streamlit's AppTest) inside the de-tools
container: one launch from the page starts one run, and a second page and a direct launch of the
same request get that run back. It cancels the run afterwards. It also seeds a template build
(files only) and promotes it from the promote page, then checks the draft landed.

As on Azure, de-tools is three containers on one localhost: `de-tools` (the QA app),
`de-tools-marimo` and `de-tools-proxy`, which share `de-tools`' network. Through the proxy,
http://127.0.0.1:18080 is the QA app and http://127.0.0.1:18080/notebooks/ is marimo's editor
(password `stack`), over the `notebooks` volume seeded from `notebooks/marimo/`.
`tests/test_de_tools_proxy.py` checks the routes through the proxy (streamlit's health and
websocket at `/`, marimo's login and password at `/notebooks/`), the seeding, and that marimo
won't start without a password. `tests/test_de_tools_postgres_notebook.py` runs
`notebooks/marimo/postgres.py` headless in `de-tools-marimo` (as `de_build`, through
`BUILD_ENGINE_SERVER`) and checks that it lists the databases and runs its query.

## Build a real product with real inputs

Azure's storage isn't reachable from a laptop, so a real build here reads its inputs from
DigitalOcean, read-only, and writes everything else to the stack: the build lands in
`builds/<product>/<build id>/`, the build engine is the stack's Postgres. One product at a time:
a real build needs most of the runner's memory.

Turn it on with the `docker-compose.real-inputs.yml` overlay. It sets, on the runner only:

- `DCPY_SETUP_EXTRA=apps.stack.dcpy_setup:setup_real_inputs`: the stack's own setup, then
  `dcpy.gde.registrations.use_digitalocean_inputs()`, which re-registers the stores recipe
  inputs read by default (`edm.recipes.datasets`, `edm.recipes.raw_datasets` for CSCL's raw GDBs,
  `edm.private`) as DigitalOcean's `edm-recipes/datasets/`, `edm-recipes/raw/` and
  `edm-private/datasets/`. Recipes don't change. Builds, drafts and published versions stay on
  the gateway.
- `DO_S3_*`: DigitalOcean's endpoint, buckets and your keys, from your shell.
- `mem_limit: 8g` (no swap), as Azure's runner; a 3 GiB input cache, as Azure's;
  `DAGSTER_AUTO_DISTRIBUTE=0`.

Guardrails:

- The input connectors refuse every write (`read_only`: their storage refuses push and delete),
  so ingest, or anything else, can't write to DigitalOcean through them. Prefer a read-only Spaces
  key all the same.
- `DCPY_S3_ENDPOINT_DENYLIST=nyc3.digitaloceanspaces.com` stays: only the read-only DigitalOcean
  connectors are exempt, every other S3 client (the `AWS_*` one, GDAL, product scripts) refuses
  DigitalOcean.
- The keys are `DO_S3_*`, never `AWS_*`, and only the runner gets them.
- `auto_distribute` starts stopped, and the stack has no destination credentials. Don't promote,
  publish or distribute a real product from the stack; everything those write stays in the stack
  anyway.

```bash
export DO_S3_ACCESS_KEY_ID=... DO_S3_SECRET_ACCESS_KEY=...      # DigitalOcean Spaces keys (1Password)
export STACK_COMPOSE_OVERLAYS=docker-compose.real-inputs.yml    # build_product.sh reads it too
docker compose -f apps/stack/docker-compose.yml -f apps/stack/docker-compose.real-inputs.yml up -d --wait
apps/stack/build_product.sh pluto                 # or: apps/stack/build_product.sh pluto 25v4
```

Docker needs more than 8 GiB of memory for this (the runner's cap plus about 1.2 GiB for the rest).

`build_product.sh <product> [version]` creates the product's build database if it's missing
(`dcpy postgres-schemas ensure`: the databases in `python/gde/dcpy/gde/postgres_schemas.yml`, with
PostGIS, dropping nothing), launches the `build` job from the de-tools container through
`apps/stack/launch.py`, the same launch helper and Dagster backend as de-tools' build page, then
follows the runner's log (each op's commands: bash, dbt, ...) until the run ends, and exits with
its status. It prints the run's URL (http://127.0.0.1:3000/runs/...). `RECIPE=recipe-minor` picks
another recipe file; `STACK_BUILD_TIMEOUT` the seconds to wait (default 4 hours). The build page
in de-tools (http://127.0.0.1:8501/lifecycle-build) launches the same run; then watch it with

```bash
docker compose -f apps/stack/docker-compose.yml logs -f --no-log-prefix de-dagster-runner
```

Then look at the result in Postgres (`psql postgresql://de_build:de_build@127.0.0.1:15432/pluto`,
schema `pluto_<build id>`) and in `builds/pluto/<build id>/` (see
[Check what landed](#archives-dagster-didnt-write)). If an op fails, fix the code (the repo is
mounted: `docker compose ... restart de-dagster-runner`) and re-execute from the failed op in the
UI.

Known gaps: inputs with `source: edm.publishing.published` (developments, lift, edde) read the
stack's own published store, which has no real products; product scripts reading S3 themselves
through the `AWS_*` client (cpdb's `fisa_typc_names.py`) read the stack's `recipes`. With no
published versions in the stack, planning finds no previous version (`VERSION_PREV`).

Reset:

```bash
docker compose -f apps/stack/docker-compose.yml exec postgres dropdb -U dagster --force pluto   # a product's build database
docker compose -f apps/stack/docker-compose.yml -f apps/stack/docker-compose.real-inputs.yml \
  up -d --force-recreate de-dagster-runner      # the runner's scratch and input cache (/tmp)
docker compose -f apps/stack/docker-compose.yml down -v                                       # everything
```

Back to the seed: `up -d --wait` without the overlay (and `unset STACK_COMPOSE_OVERLAYS`); the
runner is recreated, so its input cache, which may hold DigitalOcean files under the same
`<id>/<version>`, goes with it. The tests expect the seed: don't run them in this mode.

## Image mode: run from the image's files

The stack mounts the repo over the image's copy, so a file `apps/docker/Dockerfile.dockerignore`
leaves out of the image still works here and only fails on Azure (root `bash/` did, for PLUTO).
The `docker-compose.image.yml` overlay drops the repo mounts: the runner, de-dagster, de-tools and
its proxy run from the image's files. Build the image from your worktree first, and again after
each change you want to test:

```bash
apps/stack/build-image.sh                     # de-apps:local, from git-tracked and unignored files
docker compose -f apps/stack/docker-compose.yml -f apps/stack/docker-compose.image.yml up -d --wait
```

With real inputs as well:

```bash
export STACK_COMPOSE_OVERLAYS=docker-compose.image.yml:docker-compose.real-inputs.yml
docker compose -f apps/stack/docker-compose.yml -f apps/stack/docker-compose.image.yml \
  -f apps/stack/docker-compose.real-inputs.yml up -d --wait
apps/stack/build_product.sh pluto
```

A code change now needs `build-image.sh` and `up -d --wait` again (the services are recreated on
the new image), not a restart. Back to the mounted repo: `up -d --wait` without the overlay.

A cheap check runs without docker: `apps/dagster/test/test_image_files.py` follows what each
`products/*/recipe*.yml` runs (its commands: `bash x.sh`, `./x.sh`, `python x.py`,
`python -m pkg.mod`, `psql --file`, Python commands' modules; what those scripts source or run,
`source`/`.` and `run_sql_file`, with `$(pwd)`, `$0`'s folder and simple variables resolved, and
`cd` followed; and the package section's `layout` CSVs), and fails on any file that isn't in the
repo or isn't copied into the image by the dockerignore's allowlist. It would have caught the
missing `bash/`. It runs in the `dagster` pytest suite:

```bash
cd apps/dagster && pytest test/test_image_files.py
```

## Services

| Service | Azure counterpart | Notes |
|---|---|---|
| `de-dagster` | `de-dagster` app | `entrypoints/dagster.sh` (webserver + daemon), loads code over gRPC from `de-dagster-runner`; http://127.0.0.1:3000 |
| `de-dagster-runner` | `de-dagster-runner` app | `entrypoints/dagster-runner.sh`, code server on 4000; runs execute here |
| `de-blob-gateway` | `de-blob-gateway` app | `versity/versitygw:v1.10.0`, Azure backend; host port 127.0.0.1:17070 |
| `azurite` | storage account (flat, no HNS) | HTTPS with a self-signed cert from `certs`; host port 127.0.0.1:10000 |
| `postgres` | Dagster's Postgres flexible server | PostGIS 3.6 on Postgres 18; host port 127.0.0.1:15432; databases `dagster`, `de_apps` (catalog), `de_build` and `template` (build engine) |
| `de-tools` | `de-tools` app | `entrypoints/qa.sh`, the QA app; `DAGSTER_URL` is the webserver inside the stack, run links use the host port; http://127.0.0.1:8501 |
| `de-tools-marimo` | `de-tools`' `marimo` container | `entrypoints/marimo.sh` on de-tools' network, 127.0.0.1:2718; notebooks in the `notebooks` volume (the Azure Files share) |
| `de-tools-proxy` | `de-tools`' `proxy` container, the ingress target | `entrypoints/tools-proxy.sh` on de-tools' network, :8080; host port 127.0.0.1:18080. Runs in `nginx:1.28-alpine`, since the stack's published image may predate nginx in it; `docker-compose.image.yml` runs it in the image under test |
| `sftp-server` | an SFTP destination | `atmoz/sftp`, user `dedev`, writable `upload/`; keys in `.devcontainer/sftp/` |
| `db-init` | - | one-shot: creates the `de_apps` and `de_build` roles, their databases and `template` if missing (see `postgres-init/`) |
| `stack-init` | - | one-shot: links the ingest templates into the `ingest-templates` volume (see [Test templates](#test-templates)), creates the buckets, loads `seed/seed.zip` (`seed/seed.py`), upgrades the app schemas (`dcpy.services migrations upgrade`); on Azure the `app_db_schemas_pending` sensor does |

The Dagster services and de-tools run the `de-apps:local` image (or `DE_APPS_IMAGE`) with this repo mounted over
`/app/data-engineering`. The dcpy installs are editable and point there, so a code change only
needs `docker compose restart de-dagster-runner`. Rebuild the image only when dependencies change.

The runner's processes call `dcpy.gde.setup()` (DCP's connectors, including the read-only
`do.edm.recipes.datasets`), directly or through `DCPY_SETUP`, then `DCPY_SETUP_EXTRA=apps.stack.dcpy_setup:setup`
([dcpy_setup.py](dcpy_setup.py)), which registers two destinations from existing connector
classes: `stack.blob` (`S3Connector`, bucket `stack-destination` behind the gateway) and
`stack.sftp` (`SFTPConnector`, the `sftp-server`), and replaces DCP's GitHub approvals source with
`approvals` from marker objects in `stack-destination/approvals/`. The `dcpy` console script is
DCP's CLI.
`dcpy doctor` should pass on the runner:

```bash
docker compose -f apps/stack/docker-compose.yml exec de-dagster-runner dcpy doctor --network
```

All S3 traffic from the runner goes to `http://de-blob-gateway:7070` with the local keys
`local` / `local-secret`. Nothing in the stack has DigitalOcean or Azure credentials, unless you
turn on [real inputs](#build-a-real-product-with-real-inputs): then the runner reads its inputs
from DigitalOcean, read-only.
`DCPY_S3_ENDPOINT_DENYLIST=nyc3.digitaloceanspaces.com` makes dcpy refuse DigitalOcean outright.

The runner uses Azure's buckets and layout: `RECIPES_BUCKET=recipes`, `PUBLISHING_BUCKET=products`,
`BUILDS_BUCKET=builds`, `PRIVATE_BUCKET=recipes`. Builds and their plans land at the root of
`builds` (`builds/<product>/<build id>/`), drafts and published versions in `products`. Ingest archives land in `recipes/ingest/datasets/` and
`recipes/ingest/raw/`, and `edm.private` (files other teams hand over) uses the inbox,
`recipes/inbox/`. Inbox templates (`type: inbox`) name no bucket; their keys are relative to the
inbox.

`do.edm.recipes.datasets` (DigitalOcean's edm-recipes, read-only) points at the gateway too
(`DO_S3_*`, `DO_RECIPES_BUCKET=digitalocean-recipes`), so it reads `digitalocean-recipes/datasets/`
at the bucket root, DigitalOcean's layout. The
seed puts one dataset there, `stack_do_seed`, for a recipe input with
`source: do.edm.recipes.datasets` (see `tests/test_stack.py`).

## Seed data

`seed/seed.zip` is loaded into the buckets on every `up`. Each member is `<bucket>/<key>`. It's
maintained by hand and kept small (about 70 KB): one or two rows of each file the tests read.

template's inputs are in `recipes/ingest/datasets/<id>/<version>/`, at the versions
`products/template/recipe.yml` asks for (unpinned ones resolve to their freshest, the only
version seeded). Each is one or two
real rows of the archive on DigitalOcean with that archive's own `config.json`: nypl_libraries and
bpl_libraries 20240105 are library-era pg_dumps (`.sql`), the rest ingest parquet, and
dcp_boroboundaries_wi is one borough, simplified. Its curved input, template_curves, is a raw
archive, read as CSCL reads its GDB (`source: edm.recipes.raw_datasets`):
`recipes/ingest/raw/template_curves/2026-12-18T00:00:00-05:00/template_curves.gdb.zip`, a copy of
`products/template/tests/test_data/curves/template_curves.gdb.zip` (made by the script beside
it; regenerate both together). The builds -> distribute test builds from these too, and checks
the curves come out re-curved in the package's FGDB and linear in its shapefiles.

To change it:

```bash
cd "$(mktemp -d)" && unzip -q ~/path/to/repo/apps/stack/seed/seed.zip
# add or edit files under recipes/... (or digitalocean-recipes/...), then
rm -f seed.zip && zip -qrX seed.zip recipes digitalocean-recipes && cp seed.zip ~/path/to/repo/apps/stack/seed/
docker compose -f apps/stack/docker-compose.yml up -d --wait     # reloads it
```

## Tests

```bash
apps/stack/test.sh                          # up --wait, then pytest apps/stack/tests; extra args go to pytest
apps/stack/test.sh -m "not comprehensive"   # the smoke tier, what a PR runs
apps/stack/test.sh -m comprehensive         # the thorough round trips
```

The tests run on the host with nothing but pytest, and drive the stack through
`docker compose exec`: the `dcpy` CLI in the runner, and Dagster through
`tests/dagster_session.py`, a process in the runner that loads the definitions once and serves
what the `dagster` CLI would do (execute a job, materialize, wipe, start or stop a sensor,
evaluate a schedule's or sensor's tick), each request in a forked child. Jobs the tests execute
run in process; runs the daemon launches (sensors, de-tools) use the default executor, a process
per op. Checks read files (buckets through the gateway, the SFTP server's disk) or tables
(Postgres), never dcpy's Python API. Each test clears the destinations it writes to first
(`clear_blob`, `clear_sftp` in `tests/conftest.py`), so tests don't depend on each other.

The daemon runs with short intervals (`dagster-instance.yaml`, appended to the instance config:
the run queue every second, sensors on threads) and sensors tick on every daemon loop, every 5 s
(`DAGSTER_SENSOR_INTERVAL_SECONDS=1`; Dagster's loop doesn't go faster). Tests that wait for the
daemon wait for its ticks (`Stack.wait_for_ticks`), not fixed sleeps.

`test_stack.py` checks the stack itself; module tests go in their own files: `test_ingest.py`
(ingest, the mirror sensor; comprehensive: v2 then v1, the early exit),
`test_ingest_schedule.py` (an ingest group's schedule: a run per template; comprehensive: the
early exit on the next tick), `test_catalog.py` (the daily catalog refresh of both recipes
stores), `test_live_versions.py` (the Open Data `live_version` checks, against a seeded
receipt and catalog row), `test_builds.py` (build, promote, approve, publish, distribute), `test_compute_logs.py` (a run's
stdout and dcpy logger lines visible from the webserver),
`test_de_tools.py` and `test_de_tools_proxy.py` (de-tools; see
[Launch from de-tools](#launch-from-de-tools)), `test_real_inputs.py` (`postgres-schemas ensure`,
the read-only DigitalOcean input stores against the seeded stand-in; comprehensive:
`build_product.sh template`).

Two tiers (see [docs/testing.md](../../docs/testing.md#test-tiers-smoke-and-comprehensive)):
every new job, sensor or schedule gets a smoke round trip; thorough variants are marked
`comprehensive`, often as a test's `thorough=True` case. CI splits the smoke tier across four
runners, each with its own stack (`STACK_SHARD=k/n`, balanced by `FILE_SECONDS` in
`tests/conftest.py`: update it when a file's time changes a lot). The comprehensive tier runs
from `full_tests.yml` (nightly, by hand, or on a PR labeled `full-tests`). A summary of the
slowest stack calls per test closes each run.

`apps/stack/dcpy_setup.py` registers a test ingest group, `stack_test` (schedule
`ingest_stack_test`, stopped), of one template, `stack_scheduled_ingest_test`, which reads the
seeded `qpl_libraries` archive. Schedule tests evaluate a tick the way the daemon would
(`Stack.schedule_tick`) and execute its run requests.

### Test templates

Templates only the tests use live in [`ingest_templates/`](ingest_templates/) here, not the
repo's `ingest_templates/`, so production has no assets or runs for them: `bpl_libraries_inbox_test`
(an inbox source, seeded), its child `bpl_libraries_inbox_test_child` (ingest dependencies) and
`stack_scheduled_ingest_test`. `stack-init` links both directories into the `ingest-templates`
volume, the `TEMPLATE_DIR` (`/stack/ingest_templates`) of the runner and de-tools; a name in both
fails `up`. A new or renamed test template needs `up` again to be linked, an edit doesn't.

Test products work the same way: [`products/`](products/) here holds `stack_collect_test`, a
product we don't build (its recipe says `collect: true`), and `stack-init` links it with the
repo's `products/*` into the `stack-products` volume, the `PRODUCTS_DIR` (`/stack/products`) of
the runner and de-tools. `tests/test_collect.py` uploads a version of it to the inbox
(`recipes/inbox/published/stack_collect_test/<version>/`); the `inbox_uploads` sensor collects
and publishes it. The runner sets `DAGSTER_INBOX_SETTLE_SECONDS=5`, so an upload is collected
seconds after its last file, not minutes.

To test an image as built, without the repo mounted (what CI does on main; see
[Image mode](#image-mode-run-from-the-images-files)):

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

Every dataset an ingest template archives is an asset, `ingest/<dataset>`; its partitions are
its archived versions, added as they're archived. Schedules `ingest_open_data` and
`ingest_arcgis_feature_server` (ingest groups registered by `dcpy.gde.setup()`) launch one `ingest` run per
template; they're stopped by default.

### Archives Dagster didn't write

The `ingest_mirror` sensor (running by default, every `DAGSTER_SENSOR_INTERVAL_SECONDS`, every
daemon loop, 5 s, in the stack) reports archives Dagster didn't write, such as an ingest from the dcpy CLI, as
partitions of their dataset asset, with `source: mirror` in the metadata. It reads the version
catalog (rows first seen since its last tick), so the archive has to be in the catalog: a CLI
ingest on the runner writes through to it. To try it:

```bash
docker compose -f apps/stack/docker-compose.yml exec de-dagster-runner \
  dcpy lifecycle scripts ingest bpl_libraries_inbox_test -v 20261203 -s
```

and within a few seconds `20261203` shows up under the asset's partitions. For files copied in
by hand, materialize `version_catalog` (group `catalog`) first. Without `DCPY_CATALOG_PG_URL`,
each tick lists the store for the next 25 datasets instead, round-robin. A tick that only
reports materializations shows as skipped ("empty result"): it started no runs.

Check what landed, through the gateway:

```bash
python -c "
import boto3
s3 = boto3.client('s3', endpoint_url='http://127.0.0.1:17070', region_name='us-east-1',
                  aws_access_key_id='local', aws_secret_access_key='local-secret')
for o in s3.list_objects_v2(Bucket='recipes', Prefix='ingest/datasets/bpl_libraries/')['Contents']:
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
for b in svc.get_container_client('recipes').list_blobs():
    print(b.name)
"
```

### Version catalog

The runner's `DCPY_CATALOG_PG_URL` points at the `de_apps` database (role and password
`de_apps`), created by `postgres-init/01-de-apps.sql`: at first init, and by `db-init` on every
`up`, so an older volume gets it too. As on Azure, `public` there isn't writable by the owner.
Materialize `version_catalog` (group `catalog`) to fill it from `recipes/ingest/datasets/`;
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
- Runner scratch goes to `/tmp/dcpy-lifecycle` (`DCPY_LIFECYCLE_DATA_DIR`, the runner entrypoint's defaults), not into the mounted
  repo: each run's in `runs/<run id>` (`DCPY_LIFECYCLE_RUNS_DIR`, deleted by the
  `lifecycle_run_dirs` sensor once the run is over), pulled inputs in `cache/`
  (`DCPY_LIFECYCLE_CACHE_DIR`, pruned to `DCPY_LIFECYCLE_CACHE_MAX_GIB`), as on Azure. Ingest
  stages its work in the run's dir too, so it goes with the run.

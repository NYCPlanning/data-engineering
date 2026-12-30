# Dagster spec

Everything built in Dagster so far is a proof of concept. This spec is what we build to.

**Dagster is a super-thin wrapper around dcpy. Logic in Dagster is never GDE-specific, unless
truly unavoidable.**

## Lifecycle and Dagster

Dagster mirrors dcpy's lifecycle, never the reverse: each op is one lifecycle call, and a job
is those calls chained. So the same chain runs as plain Python.

- **Dagster calls lifecycle and services entry points only**: no connectors, clients,
  environment variables, `chdir` or key-building in an op. An op resolves its inputs, makes
  one call, and reports from the receipt.
- **A stage's output is a location: a connector and a key.** A stage takes its input
  locations and its request, pulls what it needs with `connector.pull(key)`, and returns the
  location it wrote. The connector can be the local filesystem during a run or a store
  (builds, drafts, published versions, recipes); the stage doesn't care which. It never finds
  its input from the working directory, the environment, a branch name, or wherever the
  previous stage happened to write. Promote, publish and distribute are stages whose output location is in
  a different store from their input.
- **Stages chain by value**: the location one returns is the next one's input.
- **Stages always pull; connectors make it cheap.** A stage never skips `connector.pull` on
  the assumption that its input is already on the machine. When stages run on the same
  runner, the connector avoids the transfer itself: a push can leave its local copy cached
  under the key, so the next stage's pull is free (as the recipes connector's input cache
  already does for versions it pulled). Caching is each connector's business, never a
  stage's.
- **A stage can fan out**: it returns one location per item it made, and each feeds the next
  stage on its own. Package returns one per dataset-variant (`package/{dataset}/`);
  distribute takes one dataset-variant's package and returns one receipt per destination.
  Product → dataset-variant → destination is the fan-out of the pipeline.
- **Each stage writes its own output to its store.** A stage ends by pushing its output
  folder through its configured connector, to its key: for a build, lifecycle's layout names
  it `{product}/{build id}/{stage}/`. Upload isn't a stage. A build is its build id; the
  shared prefix matters only to the store (a build is deleted whole). Each stage is handed
  the exact location it reads (package gets the build's raw outputs, not the build), so no
  stage knows where another keeps its files, and building from an earlier build's outputs
  is just handing package that build's key.
- **Every stage writes a receipt beside its output** (see Receipts and logs); Dagster's
  metadata comes from it.
- **Requests are the only configuration surface.** Dagster's run config is the request
  (`dcpy.lifecycle.launch`), and de-tools builds the same request. An override is a request
  field that supplies a stage's input location, e.g. a build's raw outputs from an earlier
  build; nothing skips a stage by flag.
- **A stage never modifies its inputs.** It writes a new location.
- **Choices by name, resolved in lifecycle**: engines, connectors and approval sources come
  from registries that dcpy.gde fills; lifecycle never imports a concrete client.

Smells: an op doing more than resolve, call, report; a stage taking a context object and
digging its inputs out of it; environment or working directory as the channel between
stages (product commands may need both, inside the stage that runs them); a separate upload
step fanning in every stage's output; returning None for "nothing to do" instead
of an empty output with its receipt; reporting that re-reads the store; flags that skip
stages; the same rule implemented twice; lifecycle naming an orchestrator.

## Assets

An asset is something that persists: an ingested dataset, a product's builds, drafts and
published versions. A partition is one version of it. Runs are jobs, not assets.
Versions come from dcpy (the catalog when configured, otherwise the stores); sensors mirror
them into Dagster as partitions and materializations.

- Assets are nouns, keyed by what persists (`ingest/<dataset>`, `<product>/builds`,
  `<product>/drafts`, `<product>/published`). Jobs are verbs (`ingest`, `build`, `publish`,
  `distribute`).
- No pointer folders (`latest/`). `latest` is the most recently archived eligible version;
  `freshest` is the highest by version order. A version is eligible if it parses under the
  dataset's scheme (declared, or else the newest archive's). Builds resolve `freshest` into the
  lock file and refuse `latest`.
- Blob storage is immutable: nothing overwrites or deletes an object, except under `builds/`,
  where whole builds are deleted, never updated in place. Emergency fixes are manual.
- Receipts and logs. A receipt is a structured record (JSON, its schema in dcpy) that a stage
  did something: written once, never changed, one per action, and read by code (sensors rebuild
  partitions from receipts; checks compare them). A stage whose output is in our stores keeps
  its receipt beside that output: ingest's `config.json`, a build's `build_metadata.json`, a
  package's `packaged_metadata.yml`. A stage whose effect is elsewhere writes
  `.../<stage>/receipts/`, e.g. distribution receipts. A log is a run's free-form output
  (Dagster's run logs, dbt's logs, command output): for people, never read by code to decide
  anything, and never the record.
- A product or dataset with a declared version scheme has its whole grid of expected versions as
  partitions: each version's successor (with the cadence where the scheme needs one), from its
  first published version through today's plus ahead (default 1), e.g. PLUTO 22v1 … 27v1,
  monthly. So a missing version shows. A schedule adds them, so partitions are never added by
  hand. Patches (e.g. 26v2.1.1) aren't generated: each gains its partition when published, is
  valid, and is never flagged or removed. Others gain partitions as versions are archived or
  published.
- Partitions are only ever added. A version outside the current scheme or cadence keeps its
  partition and its data, and `dcpy doctor --versions` flags it.

### Open: cycles
Much of our data is produced per month or quarter, and products and ingested datasets share
that cycle. Whether a partition is a version or a cycle, and how a build picks inputs for a
cycle, is undecided. Triggers between products (e.g. PLUTO → ZTL) are out of scope for now.
Direction: partitions are versions in each dataset's own scheme; every scheme maps a version to
a shared cycle grid (months, grouped into quarters), and triggers between assets work on cycles.
Our own products use `YYvN.P` with a declared cadence, except cpdb, which follows the capital
budget's cycle (`26prelim`, `26exec`, `26adopt`).

## Integration testing

End-to-end tests run in CI against the `apps/stack` compose stack, one per module (ingest,
builds → distribute, more as modules are added). No external sources, no mocking frameworks.
Every check reads files or tables, never Python calls. Expected files are hardcoded, so a
silent change in outputs fails the test.

### Stack
- Our services in compose: Dagster, PostGIS (Dagster, catalog with migrations applied, build engine),
  versitygw over azurite, an SFTP server.
- Seeded from a committed zip (a few kb): one or two rows of each file the tests read. Maintained by
  hand; the inputs shouldn't change.
- Tests run the `dagster` CLI in the runner container (jobs and assets). The daemon runs, with
  sensor intervals of a few seconds.

### Isolation
- One stack per CI job.
- Tests don't depend on each other or share data. Each clears its own destinations first.

### CI
- PRs touching `apps/dagster`, `python/*`, `uv.lock`, `apps/docker`, `products/template` or the
  fixtures: the last published image, repo bind-mounted.
- Merge to main: the newly built image; it's pushed only if the tests pass.

### Ingest
- An inbox template; two versions of its source file are seeded in azurite.
- Ingest v2, then v1: both land in recipes storage, the catalog has both, and the dataset asset
  has both partitions.
- Ingest v2 again: dcpy exits early; no files rewritten, no new materialization.
- Archive v3 with the dcpy CLI, outside Dagster: the mirror sensor adds its partition.
- Dependencies: a child of the inbox template. Ingest the parent at v1: the child is archived at
  v1 from the parent's v1, by one run in the child's pool, launched by `ingest_automation`, and
  later ticks launch no more. The webserver's asset nodes have the parent -> child edge.
- An ingest group's schedule, over a template whose source reports its version: a tick launches
  one run per template, which archives and reports the partition; the next tick's run exits
  early, with nothing written or reported.

### App database schemas
- Smoke only (round trips are in apps/dcpy_integration_tests): with the catalog downgraded to
  base, `app_db_schemas_pending` asks for `app_db_schemas` partition `catalog`, and materializing
  it brings the tables back. Teardown restores head.

### Version catalog
- The daily refresh (on by default) sweeps every store in `DCPY_CATALOG_STORES`: seeded
  versions get rows in `catalog.versions`, and a row whose archive is gone is removed.

### Builds → distribute
- template_db, its inputs seeded in recipes storage.
- Two destinations: blob storage and SFTP.
- Create a partition, then build (through package) → promote → approve → publish (packages
  included) → distribute from the published package.
- A patch: a second build of the published version, promoted as draft 2 and approved,
  publishes as the next patch, which names draft 2, its build and the approval.
- Pass: every asset materialized, the expected build and package files are in blob storage,
  publish reported each dataset's package, each destination has a distribution receipt and its
  asset was materialized from it, and each destination's files pull back through the connector
  that pushed them.

### Products we don't build
- A test product (the stack's own, linked into its PRODUCTS_DIR only) whose recipe says
  `collect: true`.
- Upload a version to the inbox: `inbox_uploads` launches `collect` once; the build and the
  published version hold the upload as it is, the published version's metadata has the upload as
  its approval, `<p>/builds` and `<p>/published` are materialized, and there's no `<p>/drafts`.

## Ingest

Ingest is one unpartitioned job: it runs dcpy's ingest for a template, at a version when the
template takes one, one op per stage (plan, extract, transform), and reports the versions it
archived as partitions of the dataset assets.
Schedules launch it per template group; dcpy exits early when the source's version is already
archived. A sensor mirrors archives that arrive any other way.

A template with `depends_on` (a child) is ingested at each version of its parents, its source
reading them at that version. dcpy owns the graph (`dcpy.lifecycle.ingest.dependencies`): a
child's versions are its parents', so its parents must share a version scheme and the child may
only restate it; unknown parents and cycles are errors too, and CI fails on any of them. In
Dagster a child's dataset asset is a real asset depending on its parents' assets, sharing their
partitions (one partitions definition per family, named after its root). Its automation
condition is eager: once every parent has v, partition v is materialized once, which ingests the
child at v. One automation sensor, `ingest_automation`, launches those runs for every child, so
the sensor count doesn't grow with the templates. A run is limited by its children's pools: each
child is in `ingest:<template>`, which dagster.yaml's default limit holds to one run at a time.
One tick sees a whole chain, so a child and its own child at v can share a run, steps in order;
so can siblings at v. Children are in their own group, `ingest_dependents`: the UI's lineage
hides edges inside a collapsed group, and parents are in `ingest`. A child with invalid
dependencies is logged and left as a reported asset, without parents or automation.

Gap: the pool and the `template` tag are separate limits. An automated run of a child (its pool,
no `template` tag) and a manual `ingest` job run of the same template (the tag, no pool) can run
at the same time. Pools are fixed per op, and the `ingest` job's ops serve every template.

Test-only templates (the stack's) live in `apps/stack/ingest_templates/`, linked in beside
`ingest_templates/` in the stack only, so production has no assets for them.

## Product builds

A build is one unpartitioned job for a product and version, one op per stage (plan, load,
transform, package, QA), each a dcpy call. It reports the build as a partition of
`<product>/builds` (its build id). Each draft is its own partition of `<product>/drafts`
(`<version>/<revision>`); published versions are partitioned by the official version, the
product's version grid. A patch is a new version, never an overwrite. Approval comes through dcpy (today, a label on the draft's
GitHub issue, which promote requests unless told not to); a sensor launches publish when a draft is approved, and publish records the
approval in the version's metadata. The build packages each dataset-variant; each is
distributed on its own. See Distribution.

Patches come from approvals too. dcpy decides what an approved draft revision R of version V
publishes as (`approvals.to_publish`), from what V and its patches were published from (each
one's build_metadata.json records its draft revision, build id and approval):
- V isn't published: V.
- R, or the build R was promoted from, is already published as V or a patch of it: nothing.
- R is older than the newest revision published: nothing.
- None of them records its draft revision (published before that was recorded): nothing;
  a patch is then published by hand (`is_patch`).
- Otherwise: V's next patch by its scheme (26v2.1 → 26v2.1.1 → 26v2.1.2), recording R, its
  build and the approval like any publish.

The run key is the draft revision, so each approval launches publish at most once, and an
approval of a version with a publish run in flight waits for it.

A product on Postgres builds in its own database, named in dcpy.gde's `postgres_schemas.yml`;
the build's stages set `BUILD_ENGINE_DB` from it (lifecycle's `build_databases`, which dcpy.gde
registers), never from the runner's env or the recipe.

A build's transform outputs parquet: one file per dataset-variant (GeoParquet for spatial data),
each exported from a build table the recipe lists, optionally renamed. A table with curved
geometry exports two files that sort together: `<name>.parquet` (linear) and
`<name>.arcs.parquet` (its arcs). Builds don't output metadata files; a recipe may add a build
step that does, outside the process. The build's package stage then makes the packages from
those files, so QA and review see exactly what ships (see Distribution > Package). A target:
today most products still export other formats from the transform, and their package section
copies them.

QA runs after package. Automated checks compare the parquet (CSCL's prod comparison becomes
parquet to parquet); GIS reviews the packages in the draft.

A build can start from an earlier build instead (`from_build: <build id>`, for a packaging or
metadata fix, or a faster dev loop): no plan, load or transform; that build's `build/` and lock
file are pulled, packaged and QA'd with the current recipe's package section and product
metadata, and uploaded as a new build of the same version, its build_metadata.json naming the
source. Later, a draft or published version could be the source too.

### Storage layout
- Builds are disposable, in their own bucket: `builds/{product}/{timestamp}-{version}/{plan|build|package|qa}/`, deleted after 90 days by the container's lifecycle rule.
- Drafts and published versions are kept, in `products`: `{product}/{version}/draft/{revision}/`, `{product}/{version}/published/`.
- A build's packages: `{product}/{build id}/package/{dataset}/`; promote and publish copy them
  with the rest: `{product}/{version}/published/package/{dataset}/`.
- Distribution receipts are kept with their version:
  `{product}/{version}/distribution/receipts/`.
- Packages made from BYTES (the stopgap, Distribution > Package):
  `{product}/{version}/packages/{dataset}/`. One function (dcpy's `packages.package_key`)
  says which folder is a dataset's package, from the stored version: its
  `published/package/{dataset}/` when the version holds one, else this one. The stored version
  is the record; today's recipe never re-routes an old version.
- Azure only. DigitalOcean keeps its layout; the migration copy rewrites old paths.

### Later
- Runs from a branch or SHA.

## Distribution

A product is built, reviewed and published whole, packages included; its datasets leave one by
one. Each dataset's package goes to that dataset's destinations in product metadata (Open Data,
BYTES, SFTP, ...).

### Assets
- `<product>/<dataset>.package`: the dataset(-variant)'s package at a version, the folder external
  users are pointed to: fully packaged, with its metadata. Publish materializes it, a partition
  per package folder the published version holds (or a package-from-BYTES run does), with the
  folder in its metadata; the mirror reports published package folders written elsewhere. Its
  materialization by a run drives distribution.
- Which datasets have a package asset: those the recipe's `package` section names, and those
  with destinations in product metadata. Assets are defined when the code loads, from recipes
  and product metadata, never from folders found in the stores: a package folder for anything
  else (a dataset dropped from the recipe) has no asset, and the mirror leaves it out.
- `<product>/<dataset>.<destination>`: that version pushed to a destination, one asset per
  destination in the dataset's metadata.
- Both share `<product>__published`'s partitions: a dataset has its product's versions. A dataset
  held back at a version has no materialization there.
- The key's last segment names the dataset, so the asset graph reads without the path. Kinds
  (`package`, `socrata`, `bytes`, ...) and tags (`dataset`, `destination`) carry the type.
- Groups: `product_<product>` (builds, drafts, published) and `product_<product>_distribution`.
- Variants (e.g. clipped and water-included): later. A dataset with variants gets
  `<dataset>.<variant>.package` and `<dataset>.<variant>.<destination>`. Until product metadata
  declares them, every dataset has one.

### Package
- A dataset-variant's package is one folder of its files and attachments, made by the build's
  package stage, reviewed in the draft and copied by publish. Never rewritten; a fix is a new
  draft (or a patch version once published).
- The recipe's `package` section lists output files. Each names its dataset(-variant), its input
  build files (one, or many: e.g. a file geodatabase's layers), a format and a filename. Formats:
  parquet, shapefile, file geodatabase, CSV, fixed-width DAT, and copy (a file as the transform
  exported it). Curves are recurved for formats that hold them (file geodatabase) and linearized
  otherwise. A build file may go into more than one dataset's package. A product can name a
  Python module (e.g. `products/<p>/package.py`) for what nothing declarative covers.
- Product metadata describes data, not its construction: which files a package holds and how
  they're assembled is the recipe's (product metadata has no `assembly`: a zip a destination
  gets is a file the package section makes, with `archive:` or `zip:`). An entry matched to a
  product-metadata dataset file is stamped from it (Esri layer documentation, shapefile XML),
  and the dataset's attachments (OTI data dictionary) are generated. Product metadata isn't
  required: without it, files are packaged unstamped.
- Packages carry product metadata as it was at build time. A later change to product metadata
  touches no package.
- Stopgap: products without a package section, whose files GIS edits on BYTES, are packaged
  from BYTES after publish (`package_datasets`, launched from de-tools) until GIS's steps move
  into our package sections; then the from-BYTES path goes. It refuses a dataset whose
  published version already holds its package from the build. A file BYTES serves inside a zip
  is named by its BYTES destination entry (`unzip:` its member, or `shapefile_layer:`; see
  `dcpy.lifecycle.destination_files`), and packaged at its product-metadata path.

### Distribute
- Distribute reads only the package (`published/package/{dataset}/` when the published version
  holds it, else the package made from BYTES), never BYTES or the build.
- Each push writes a distribution receipt:
  `{product}/{version}/distribution/receipts/{dataset}.{destination}/{timestamp}.json`.
  Distribution receipts are the record of distribution; `builds_mirror` reports them like builds
  and drafts. Pushing a version again writes another receipt.
- A sensor launches distribute when a run materializes a package (publish, or packaging from
  BYTES), to each of that dataset's destinations without `auto: false`, once per (product,
  version, dataset). It ignores the mirror's reports, so a backfill never pushes.
- One distribute run executes at a time, across products (the `distribute` concurrency pool,
  dagster.yaml), so pushes don't overload Socrata; the others wait in the queue.
- Product metadata sets `auto: false` per destination; BYTES has it by default. Those, and
  re-pushes, are launched from de-tools.
- A destination asset keeps every version pushed; a `live_version` asset check on each Open Data
  destination says whether the version live there (the version catalog's `destination` rows) is
  the newest receipt's that published. Another version live warns: an edit or publish made on
  Socrata by hand, or a push that half-failed. No receipt, or no live version known (catalog
  unset or unreachable), passes with a note. Run daily after the catalog's nightly refresh, and
  on demand. Other destination types join once their live version can be read.

### Products we don't build
Some products are made by other teams, e.g. MIH areas, drawn by GIS. They have builds and
published versions, but no drafts.
- GIS uploads to the recipes inbox, `inbox/published/{product}/{version}/`. The upload is the
  approval.
- A sensor on the inbox launches the build, whose one stage collects the files; the build then
  publishes. No QA issue.
- Until GIS uploads to us, the build collects from BYTES and is launched from de-tools.
- From published on, they're distributed like any product.
- The marker is the recipe: `products/<p>/recipe.yml` with `collect: true` and nothing else. It
  makes the product buildable (so it gets assets), and its build is the `collect` job.

### Later
- Holding back a dataset with a line on the approval issue.
- Pin a product-metadata ref per build, to package history (wants product-metadata in its own
  repo).

## Launching runs

Runs are launched from de-tools, not Dagster's UI. dcpy defines each job's request (e.g.
product, version, git ref); the Dagster job's config is that model, and de-tools builds its
forms from the model's schema and launches through Dagster's API. The CLI takes the same
requests.

- Anyone with de-tools access can launch any job; no per-user permissions.
- A launch identical to a queued or running run returns that run instead of starting another;
  runs for the same product or template never run at the same time.
- de-tools has a connectors page: every configured connector and every source host, with a
  button to check connectivity from inside the VNet (`dcpy doctor --network`).

## Runners

Undecided; the options and a proposal are in [RUNNERS.md](RUNNERS.md). Whatever we pick:

- One run's failure (memory, disk, a crash) never takes another run with it.
- Deploying code never kills a running run.
- Any run can be re-executed from its failed op, whatever happened to the machine it ran on:
  op outputs and stage hand-offs live in blob or Postgres, never only on a runner's disk.
- Each product declares its size once; the runner and the tools' caps follow from it.
- The webserver shows every run's logs.

## Migration

Product builds move first: on Azure they read recipes from DigitalOcean, reachable from our
VNet for a year. Then recipes move. Each move is a hard cutover; we don't straddle. The POC is
tagged, then deleted, when this work starts.

### Builds
- Every product listed gets its assets and jobs generated; making each one work is the next
  step, product by product.
- Config only: recipes connector on DigitalOcean, builds/drafts/published on Azure.
- GitHub Actions ingest can't reach Azure's catalog; Dagster refreshes it from DigitalOcean on
  a schedule until recipes move.
- Cutover, once every product builds on Azure: disable the GitHub Actions build workflows, copy
  `edm-publishing` to Azure (de-tools compares against past versions), switch over.

### Recipes and ingest
- Every ingest template gets its dataset assets generated, as for builds.
- Cutover: disable GitHub Actions ingest, copy recipes to Azure without `latest/` folders,
  switch the recipes connector, start Dagster ingest.
- After the copy, refresh the version catalog (`version_catalog` asset); the mirror sensors then
  report every copied version.

### Out of scope
- GIS's own migration. It gets a separate plan; they reuse our Dagster.

## dbt builds

dbt runs inside the build job's transform op, through dcpy. Its models aren't Dagster assets:
build tables only last for a build. Per-model status and timing are reported as metadata on
the build.

## Later

- Event log: a dcpy-services handler records lifecycle events (built, published, distributed, ...)
  to Postgres; code emits them through `dcpy.lifecycle.events`.

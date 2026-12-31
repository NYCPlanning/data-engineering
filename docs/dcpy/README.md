# dcpy Package Structure

`dcpy` is our internal, product-agnostic Python package — utilities, connectors, and
the `lifecycle` code that orchestrates a data product from source to distribution. It's split into
separate installable packages (`dcpy-utils`, `dcpy-connectors`, `dcpy-lifecycle`, …) under
`python/*/`, joined into one [uv workspace](../development.md) and merged into a single `dcpy`
namespace package at import time — see [Installing dependencies](#installing-dependencies) below.

## Layers

dcpy is layered — **a package imports only from its own layer or a lower one:**

1. **`dcpy-utils`** (+ **`dcpy-geosupport`**) — pure, foundational packages; no dependencies on
   other dcpy packages.
2. **Everything else** — `dcpy-connectors`, `dcpy-data`, `dcpy-geospatial`,
   `dcpy-product-metadata`: may depend on `dcpy-utils` and (where declared) each
   other, must not depend on `dcpy-lifecycle`.
3. **`dcpy-lifecycle`** — the stages (`ingest`, `builds`, `package`, `distribute`, `validate`),
   their shared base, and cross-stage `scripts`; wires everything together.
4. **`dcpy-services`** — live services on top of lifecycle, e.g. the version catalog (Postgres).
   Depends on lifecycle like the apps do; nothing in the layers below imports it.
5. **`dcpy-gde`** — the house package: DCP/GDE-specific code and config that isn't library code,
   e.g. `dcpy.gde.setup()` (DCP's connectors, version schemes and ingest groups), DCP's CLI
   (`python -m dcpy.gde`, the `dcpy` console script), DCP's own connectors
   (`dcpy.gde.connectors`: Bytes, Open Data, GIS, Checkbook NYC, the web scrapers), and the
   capital budget and Geosupport version schemes (`dcpy.gde.versions`). Depends on lifecycle and
   services; nothing else in dcpy imports it. Entry points call its `setup()`.

This hierarchy isn't just convention: each package
declares its actual dcpy dependencies in its own `pyproject.toml`, so `uv sync --package dcpy-X`
installs only `X` and what it depends on — an import that crosses the boundary fails outright, and
CI syncs and tests every package in isolation to catch it (see [testing.md](../testing.md)).
Per-package detail, the real dependency graph, and known deviations live in the
[architecture doc](./architecture.md).

## Installing dependencies

For local dcpy development, sync the whole workspace into one shared virtual environment:

```bash
uv sync --all-packages
```

This installs every `dcpy-*` package (plus `apps/qa`, `apps/dagster`, `apps/notebook-server`)
against the committed `uv.lock`. Because everything then shares one venv, code in one package can
accidentally import a sibling that isn't a declared dependency and still pass locally — that's what
the isolated per-package CI job and each package's `test/test_package_boundary.py` exist to catch
(see [testing.md](../testing.md)). To reproduce that check locally, sync just one package instead:
`uv sync --package dcpy-<name>`.

## Data stores

`lifecycle` and `connectors` read and write three stores, on Azure (Blob through the versitygw S3
gateway, and Postgres):

- **`recipes`** (`RECIPES_BUCKET`; `edm-recipes` on DigitalOcean) — our data lake / long-term
  store. All ingested source data is versioned here (under `ingest/`) and never deleted, and
  files handed to us sit in its `inbox/`. Supplies (almost) all source data for builds.
- **`products`** (`PUBLISHING_BUCKET`; `edm-publishing` on DigitalOcean) — drafts and published
  versions, for other teams, packaging, and distribution; holds the full product "package"
  (multiple datasets, multiple formats) per version. Kept.
- **`builds`** (`BUILDS_BUCKET`; `edm-publishing/builds/` on DigitalOcean) — every build and its
  plan, as each of its stages pushes it. Disposable: a container lifecycle rule deletes them after 90 days.
- **The build engine** — a PostgreSQL server used as the **build/transform engine**, not for
  persistence (`edm-data` on DigitalOcean). A build loads source data from the recipes bucket
  into it, runs transforms (mostly PostGIS SQL), then exports results back to the publishing
  store. Tables persist only through a build cycle (useful for QA/debugging).

Azure has no private bucket: `PRIVATE_BUCKET` is the recipes bucket. No bucket, folder or
database on Azure has an `edm-` or `db-` name.

Full cloud inventory (apps, compute, Azure plans) is on the Cloud Infrastructure wiki page.

### Which store a process uses

The stores are Azure Blob, reached through the versitygw S3 gateway. Every S3 client resolves its
endpoint through `dcpy.utils.s3.resolve_endpoint`: `AWS_S3_ENDPOINT` is required (no default),
and a host on `DCPY_S3_ENDPOINT_DENYLIST` (comma-separated) is refused, unless the connector is
exempt (see [Reading DigitalOcean's recipes](#reading-digitaloceans-recipes)).

### Setup: what a process registers

Lifecycle's registries (connectors, version schemes, ingest groups) start empty, or with generic
defaults, and are filled in Python by a setup function. DCP's is `dcpy.gde.setup()` (dcpy-gde,
`python/gde/dcpy/gde/registrations.py`): the `edm.*` stores, `do.edm.recipes.datasets` (below),
sources (`socrata`, `file_download`, the scrapers, ...), SFTP hosts (`ginger`, `axway`), the
version schemes, the ingest groups and the build engines. Every entry point that needs DCP's config calls it:

| Entry point | |
|---|---|
| `python -m dcpy.gde ...`, the `dcpy` console script | DCP's CLI: `setup()`, then lifecycle's, connectors', utils' and services' commands under their usual names (`lifecycle`, `connectors`, `utils`, `services`) and `doctor` |
| `apps/dagster/definitions.py` | the Dagster code location; every run process loads it |
| `apps/qa/src/index.py` | de-tools |
| a script of your own | `import dcpy.gde; dcpy.gde.setup()` before using lifecycle |

Every other process gets it from the environment: on first use of a registry (connectors, version
schemes, ingest groups), if no setup has run, lifecycle runs `DCPY_SETUP=module.path:function`,
then `DCPY_SETUP_EXTRA`. The root `.envrc`, `.devcontainer`, the `de-apps` image, the stack and
`bash/docker_container_setup.sh` (CI) set `DCPY_SETUP=dcpy.gde:setup`, so `python -m dcpy ...`,
product scripts and modules that import the registry are configured too. A setup that ran already
(`python -m dcpy.gde`'s) isn't run again. A bad value fails the first lookup, naming the variable.
Unit tests of the generic packages unset it.

Without `DCPY_SETUP`, `python -m dcpy` (lifecycle), `python -m dcpy.services` and the package
CLIs run with base registrations only: no connectors, lifecycle's default version schemes, no
ingest groups. They say so and point at `DCPY_SETUP` and `python -m dcpy.gde`.

`setup()` is idempotent. Env vars are read in plain Python when a connector is first looked up, so
an unset one fails only the connector that uses it, naming the variable. Then it runs one overlay
hook, `DCPY_SETUP_EXTRA=module.path:function`, for a process's own additions: the local stack sets
`apps.stack.dcpy_setup:setup`, which registers `stack.blob` and `stack.sftp`.

To register in code (`dcpy.lifecycle.connector_registry.connectors`, the registry lifecycle uses):

```python
connectors.register(my_connector)                     # an instance
connectors.register_factory(                          # built on first lookup
    SFTPConnector,
    conn_type="partner.sftp",
    kwargs=lambda: {"hostname": os.environ["PARTNER_HOST"], "username": "me"},  # read then
    origin="my_package",                              # shown by `dcpy doctor -v`
)
versions.register_scheme(MyScheme, origin="my_package")
groups.register_group(IngestGroup(name="weekly", cron="0 6 * * 1", templates=["a", "b"]))
```

Tests can `register` a connector over one that's set up; `connector_registry.reload()` clears the
registry and runs the setups that ran again.

### Version schemes

Version schemes say how version strings parse, order and bump (`dcpy.lifecycle.versions`:
`parse`, `sort`, `bump`, `is_newer`, ...). Below lifecycle a version is an opaque string;
connectors list and compare them as strings and never parse them. `dcpy.gde.setup()` registers,
in order:

```
MajorMinor         # 24v2, 24v2.1, 24v2.1.3
Date               # 2024-01-01, 20240101, 2024-01, 202401, 2024, 24Q1, FY2024 (+ .N patches)
SchoolYear         # 2025-26, 2025-2026
CapitalBudget      # 24prelim, 24exec, 24adopt, 24adopt.1 (dcpy.gde.versions)
GeosupportRelease  # 26a .. 26d (dcpy.gde.versions)
```

- Each is a `Version` subclass, registered with `versions.register_scheme`. `parse` tries them in
  order and takes the first match. Registering one again does nothing.
- When none is registered, lifecycle's own `MajorMinor`, `Date` and `SchoolYear` are used.
- A scheme's `cycle()` is the month or quarter a version is for, where the scheme alone tells:
  `26b` is 2026 Q2; `26prelim` is 2026-01, `26exec` 2026-04 and `26adopt` 2026-06 (the capital
  budget's releases in calendar year 2026, for fiscal year 2027; see
  [the capital planning glossary](../glossary-capital-planning.md)).
- A scheme's `next(cadence)` is the version after one (`versions.successors` iterates): `26b`
  -> `26c` -> `26d` -> `27a`; `26prelim` -> `26exec` -> `26adopt` -> `27prelim`; `24Q4` -> `25Q1`.
  `major_minor` and day dates (`2026-05-01`) take their rhythm from the product's `cadence`
  (PLUTO's `{per_year: 4, minors: 2}`: `26v4.1` -> `26v4.2` -> `27v1`) and raise without one.
  `dcpy.lifecycle.product_versions.grid` is a product's versions from its first published one
  through today's, plus the cadence's `ahead` (default 1).
- Each scheme has a name (`major_minor`, `date`, `school_year`, `capital_budget`,
  `geosupport_release`; `dcpy doctor -v` lists them).
- A scheme implements `try_parse` (return `None` for a string that isn't one of its versions),
  `label`, `bump`, and ordering. A `Date` orders against another scheme's version by
  `calendar_year`, and raises for two versions in the same year.
- Draft and plan revisions (`1-my-draft`, `2_note`) aren't schemes; they have their own parsers.

`latest` (most recently archived) and `freshest` (highest) choose only among a dataset's
eligible versions (`versions.eligibility`):

- A version no scheme parses (`test`, `$VERSION`, `2024_draft_5`) is skipped, with a warning.
  It's an error only when nothing is left.
- An ingest template can declare its scheme by name, `version_scheme: school_year`. Ingest then
  refuses to archive a version outside it, and only that scheme's versions are eligible.
  `validate_definitions` checks the name is registered.
- Without one, only versions in the scheme of the most recently archived parseable version are
  eligible: `dcp_facilities` (dates, then `23v2` .. `26v1`) compares only its `NNvN` versions.
  Where there are no archive times (published products), it's the scheme whose newest version
  falls in the latest year; a tie is an error.

`dcpy doctor --versions` (and the QA app's Version Health page) lists the datasets that skip
versions, recipe inputs first, with the recipes that would resolve their freshest version.

### Ingest groups

Templates ingested together, for a scheduler (`dcpy.lifecycle.ingest.groups`). DCP's are
registered by `dcpy.gde.setup()`, taken from the GitHub Actions ingest workflows: `open_data` and
`arcgis_feature_server` on their crons, `bytes_quarterly` without one (its templates need the
quarter's version). A scheduler launches one ingest per template and relies on ingest's early
exit: with `push` and no `overwrite`, ingest resolves the source's version first and stops
before downloading anything when every dataset has it archived already.

A group has `templates`, an optional `cron` and a `timezone` (default America/New_York).
`dcpy lifecycle launch choices` lists them.

### Build engines

The databases builds load into and export from: `postgres` and `duckdb`, the names a recipe
input's `destination` uses. The database code is in dcpy-utils: `dcpy.utils.engines.Engine`, a
protocol (`relation`, `table_exists`, `geometry_columns`, `read_geodataframe`,
`query_to_parquet`, `cast_double`) that `PostgresClient` and `DuckDBClient` implement.
Lifecycle holds only a registry of them (`dcpy.lifecycle.builds.engine`) and never constructs a
client: a setup registers a factory per name, and lifecycle looks up the build's engine by name,
passing the build's schema and, for `duckdb`, its DuckDB file.

```python
from dcpy.lifecycle.builds import engine
engine.register_engine("duckdb", lambda *, schema, path: MyEngine(path, schema), origin="me")
engine.for_recipe(recipe)  # "duckdb" when every input loads into DuckDB, else "postgres"
```

`dcpy.gde.setup()` registers both; its `postgres` reads `BUILD_ENGINE_SERVER` and
`BUILD_ENGINE_DB` when it's built, failing with the variable's name when one is unset. Export
gets the build's engine from the registry; load still constructs its own clients.

### `dcpy doctor`

Checks this process's config, one line per section, like `flutter doctor`:

```
$ dcpy doctor
[✓] Setup (dcpy.gde)
[✗] Connectors (25 of 26 build)
    ✗ do.edm.recipes.datasets: ConnectorConfigError: Environment variable DO_S3_ACCESS_KEY_ID isn't set
    ...

! Doctor found issues in 1 section.
```

- **Setup**: the setups that ran, in order, and how (`dcpy.gde via DCPY_SETUP +
  apps.stack.dcpy_setup:setup` from `python -m dcpy` in the stack), with a `[!]` pointing at
  `DCPY_SETUP` and `python -m dcpy.gde` when none did; `AWS_S3_ENDPOINT` and
  `DCPY_S3_ENDPOINT_DENYLIST`.
- **Connectors**: builds every registered connector; a failure names its cause, e.g. the missing
  env var.
- **Version schemes**: the registered schemes in the order `parse` tries them, and the setup
  that registered each (`-v`).
- **Build engines**: the registered engines and who registered each, without building them
  (building one connects); a `[!]` for `postgres` or `duckdb` unregistered.
- **Version health**: only with `--versions`, which lists the recipes store: datasets whose
  `latest`/`freshest` skip versions, recipe inputs first. `[✗]` for an unpinned recipe input
  with no eligible version, `[!]` for one with skipped versions.
- **Storage destinations**: each `type: storage` destination in product metadata, with a `[✗]`
  for an invalid config or a connector that isn't registered (see
  [Storage destinations](#storage-destinations)). Only with `--products`: it loads all product
  metadata, which takes a few seconds.
- **Stores**: the connector each stage uses for its stores (`DCPY_BUILDS_CONNECTOR` and the rest,
  see below), with a `[!]` for one that isn't registered; `-v` also lists the installed `dcpy-*`
  packages, so you can see whether a house package like dcpy-gde is there.
- `-v` shows every check: each connector's class, the setup it came from, and its kwargs with env
  vars filled in and secrets masked (any key containing key, secret, password or token). A
  connector exempt from the denylist says `(exempt from DCPY_S3_ENDPOINT_DENYLIST)`.
- No network calls by default. `--network` makes one call per storage connector (does its root
  exist?) and reports each.
- Exits 1 on any `[✗]`; `[!]` is a warning.

The report itself is generic (`dcpy.connectors.doctor`). Other packages add sections with
`dcpy.lifecycle.doctor.register_section`.

### Which connector a stage uses

Lifecycle stages find their stores by connector name in that registry. Each default can be
overridden by env var:

| Env var | Default connector | Used for |
|---|---|---|
| `DCPY_INGEST_RAW_CONNECTOR` | `edm.recipes.raw_datasets` | ingest: raw archive |
| `DCPY_INGEST_DATASETS_CONNECTOR` | `edm.recipes.datasets` | ingest: processed archive |
| `DCPY_RECIPES_CONNECTOR` | `edm.recipes.datasets` | builds: freshest recipe versions |
| `DCPY_BUILDS_CONNECTOR` | `edm.publishing.builds` | builds |
| `DCPY_DRAFTS_CONNECTOR` | `edm.publishing.drafts` | drafts |
| `DCPY_PUBLISHED_CONNECTOR` | `edm.publishing.published` | published |
| `DCPY_PLAN_CONNECTOR` | `edm.publishing.plan` | plans |

A recipe's input `source` (default `edm.recipes.datasets`) is a connector name of its own. Build
planning reads an input's version, file type, name, archive date and url through that connector,
whenever it's an ingest archive (`dcpy.connectors.ingest_datastore.Connector`).

Where in the buckets things go:

| Env var | Default | Effect |
|---|---|---|
| `RECIPES_BUCKET` | `recipes` | the recipes bucket: ingest's archives and the inbox. DigitalOcean's workflows set `edm-recipes`. |
| `RECIPES_BUCKET_ROOT_FOLDER` | `ingest` | folder ingest's `datasets/` and `raw/` sit under in the recipes bucket: `recipes/ingest/datasets/...`. Set it empty for the bucket root. Applies to `edm.recipes.*` and `dcpy.lifecycle.stores.recipes`, not `edm.private`. Slashes are stripped. The local build cache keeps `datasets/<id>/<version>/`. |
| `PRIVATE_BUCKET` | the recipes bucket | bucket for `edm.private`: private datasets, files other teams hand over that builds read as they are (no config.json; `source: edm.private` on a recipe input). In the recipes bucket they sit in the inbox, `recipes/inbox/<id>/<version>/`, beside the inbox files ingest templates read; in a bucket of their own (DigitalOcean's `edm-private`), under `datasets/` at its root. Listing `edm.private`'s ids on Azure lists every inbox folder; builds only read `<id>/<version>`. |
| `INBOX_ROOT_FOLDER` | `inbox` | the recipes bucket's inbox folder, where `edm.private` reads on Azure, and where `type: inbox` template sources read (see below). |
| `PUBLISHING_BUCKET` | none (required) | the publishing bucket: drafts and published versions (`products` on Azure, `edm-publishing` on DigitalOcean). |
| `BUILDS_BUCKET` | unset: `PUBLISHING_BUCKET` | the bucket builds and their plans go in (`edm.publishing.builds`, `edm.publishing.plan`). Set to a bucket of their own (`builds` on Azure), builds sit at its root, `builds/<product>/<build id>/`. Unset, or the same as `PUBLISHING_BUCKET`, they share the publishing bucket under `builds/`, DigitalOcean's `edm-publishing/builds/<product>/<build id>/`. Promoting copies a build across into the publishing bucket. |

Files handed to us that ingest templates read sit in the inbox. Such a template names no bucket:

```yaml
ingestion:
  source:
    type: inbox
    key: dep_wwtc/{{ version }}/dep_wwtc.csv   # RECIPES_BUCKET/INBOX_ROOT_FOLDER/<key>
```

`inbox` is an `S3Connector` dcpy-gde registers on `RECIPES_BUCKET` with `INBOX_ROOT_FOLDER/` as
its prefix: `recipes/inbox/<key>` on Azure, `edm-recipes/inbox/<key>` with DigitalOcean's env.

Products made elsewhere and handed over to us (MIH, zoning, ...) are uploaded to the inbox too,
`inbox/<product>/<version>/{dataset}/{filename}`, and built from there (`source: edm.private`;
see [Products made elsewhere](./architecture.md#products-made-elsewhere)). `bytes.products`
(dcpy-gde) reads the same layout from BYTES, for versions that were never uploaded.

### Reading DigitalOcean's recipes

Builds can read archives that stayed on DigitalOcean through read-only connectors:
`do.edm.recipes.datasets` (edm-recipes, `datasets/` at the bucket root),
`do.edm.recipes.raw_datasets` (its `raw/`) and `do.edm.private` (edm-private, `datasets/`).
`dcpy.gde.setup()` always registers them; each is built on first lookup, so it needs its keys only
when it's used. Point an input at one:

```yaml
inputs:
  datasets:
  - name: dcp_mappluto
    version: 24v1
    source: do.edm.recipes.datasets
```

| Env var | Default | |
|---|---|---|
| `DO_S3_ACCESS_KEY_ID`, `DO_S3_SECRET_ACCESS_KEY` | required | DigitalOcean keys. Never the `AWS_*` ones: looking a connector up without them fails, naming the variable. |
| `DO_S3_ENDPOINT` | `https://nyc3.digitaloceanspaces.com` | |
| `DO_RECIPES_BUCKET` | `edm-recipes` | |
| `DO_PRIVATE_BUCKET` | `edm-private` | |

The connectors refuse writes (`read_only=True`: their storage refuses every push and delete), and
they're exempt from `DCPY_S3_ENDPOINT_DENYLIST` (`s3_denylist_exempt=True` in their kwargs): a
process can deny DigitalOcean to everything else and still read these archives. The exemption is
per connector, set where it's registered, and covers only the endpoint the connector names, never
`AWS_S3_ENDPOINT`. Any S3-backed datastore can carry it, but these are the only ones that should.

`dcpy.gde.registrations.use_digitalocean_inputs()` goes one step further, for a process that
should build from real inputs but write nowhere real: it re-registers the stores recipe inputs read
by default (`edm.recipes.datasets`, `edm.recipes.raw_datasets`, `edm.private`) as those
DigitalOcean connectors, so every recipe reads DigitalOcean unchanged, and ingest into them fails.
The local stack's real-inputs mode uses it (`apps/stack/README.md`).

### Versions in product metadata

Product metadata names a product's version as `{{ version }}`, in descriptions ("Current
version: ..."), BYTES urls and versioned filenames (`nychdb_ctract_{{ version | lower }}_csv.zip`).
It's rendered with the version a process works on: packaging and distributing pass theirs to
`dcpy.lifecycle.product_metadata.load(version=...)`, and a build's package stage the build's.
Rendering covers every product at once, so read only the product of that version from it.
Loaded without one (validation, `dcpy doctor`, launch forms), `{{ version }}` renders as
`VERSION`. Product metadata commits no version at all: a package or distribute request without
one takes the product's newest published version (`destination_versions.newest_published`:
the version catalog's published rows when it's configured, else the published store's listing
in the product's version order), and so do the QA app's launch forms. A dataset held back at
an older version just isn't packaged.

### Storage destinations

Any registered storage connector (`filesystem`, `s3`, `sftp`, a `PathedStorageConnector`, …)
can be a distribution destination. In product metadata, give the destination `type: storage`
and name the connector in `custom`:

```yaml
destinations:
  - id: partner_sftp
    type: storage
    custom:
      connector: partner.sftp                 # a name in the connector registry
      path: "{product}/{version}/{dataset}"   # the default; also {destination_id}
    files:                                    # optional
      - id: primary_csv
      - id: readme
```

Distribute writes each listed file under `path`, by its destination filename. With no `files`,
it writes the whole package folder there, keeping its layout. `--metadata-only` writes only
metadata files (`is_metadata: true`, or, for a whole package, `attachments/` and the top-level
files). `--publish` does nothing: plain storage has no publish step. Files are overwritten, and
nothing is written if any is missing from the package.

Where the storage is (bucket, host, credentials) belongs to the connector's registration;
where in it the files go belongs to the destination. Product metadata validation checks the
`custom` block, and `dcpy doctor --products` flags a storage destination whose connector isn't registered.

### Publishing layout

Every path in the builds and publishing buckets is built by `PublishingLayout` in
`dcpy.lifecycle.stores.models` (keys' `.path`, the store connectors, promotion), and
`models.bucket_for(key)` says which bucket a key is in:

| What | Bucket | Path |
|---|---|---|
| build | `BUILDS_BUCKET` | `{product}/{build id}/{plan\|build\|package\|qa}/` (`builds/` in front while it shares `PUBLISHING_BUCKET`) |
| draft | `PUBLISHING_BUCKET` | `{product}/{version}/draft/{revision}/{stage}/` |
| published | `PUBLISHING_BUCKET` | `{product}/{version}/published/{stage}/` |

Only the builds store's keys may be rewritten or deleted; drafts and published versions are
immutable.

A build id is `{timestamp}-{version}`, e.g. `20261205T1432-26v1` (`models.make_build_id`), and
nothing else: it's the version string the builds and plan connectors take. Planning assigns
it and writes it to the lock file's `build_name`, which the stages and the build directory read. Branch, SHA and
launcher go in the build's metadata, not its path.

Promoting a build copies the whole build, stage folders and all, into the draft, and publishing
copies the whole draft. Reading a file from a draft or published version reads its `build/`
folder (`LAYOUT.files_path`; pass `stage=` to a connector for another), which is where a build's
output and `build_metadata.json` are.
A recipe input from a draft or published version reads that folder too, a whole folder or one
file (`custom: {stage: package}` picks another).

Builds are disposable: on Azure, a lifecycle management rule on the storage account deletes blobs
under `builds/` 90 days after they were last modified. That's storage account config, not dcpy
code. Drafts and published versions are kept.

DigitalOcean's layout (`{product}/{publish|draft|build|plan}/{version}/...`) appears only in
`models.migrate_digitalocean_key`, which maps its keys for the copy. A DigitalOcean version is one
build's output, so it lands in `build/`: `pluto/publish/25v1/x` to `pluto/25v1/published/build/x`,
`pluto/draft/25v1/2/x` to `pluto/25v1/draft/2/build/x`. Builds, plans and `latest/` folders map
to `None` and aren't copied.

### Latest and freshest

There are no pointer folders: nothing writes `latest/` (or `freshest/`), in the recipes store or
in publishing, and listings skip the `latest/` folders still on DigitalOcean. Both are computed
from what's archived:

- **freshest**: the highest version by version order (`versions.freshest`, using the
  [version schemes](#version-schemes-version_schemes)). Planning resolves a recipe input with no
  version, or `version: freshest`, to it and pins it in the lock file. Versions no scheme parses
  are skipped with a warning naming them, unless the most recently archived version (latest) is
  one of them: then it's an error, since where the newest data sorts is unknown. Also an error:
  nothing parses, or two versions can't be ordered (a `Date` and a `MajorMinor` in the same
  year). Pin the input, or register a scheme. In publishing, which has no archive times, any
  unparseable version is an error.
- **latest**: the most recently archived version, by archive date (config.json's run timestamp,
  then date-created, then last-modified): `ingest_datastore.Connector.get_latest_version`, and
  the catalog's `is_latest`. For QA and debugging. A recipe input that asks for `latest` fails
  validation.

Both work on any ingest datastore connector, `do.edm.recipes.datasets` included, by listing, or
through the catalog's `version_index` when planning is given one. A product's freshest release
(`copy_freshest_release`, `bump_latest_release`) is computed from the published listing the same
way.

### Product names

A product has one name: its `products/<name>` folder, which is also its product-metadata
product (`product-metadata/products/<name>`), its recipe's `product:` and its prefix in the
publishing store (`pluto/26v1/published/...`, `builds/pluto/<build id>/...`). Products with
metadata and no folder go by their metadata name. `dcpy.lifecycle.products` lists them, and
would hold any exception; there are none (ceqr, `db-ceqr` on DigitalOcean, is `ceqr`). Nothing
on Azure has an `edm-` or `db-` name: not a bucket, folder or database. DigitalOcean's `db-*`
prefixes appear only in the copy's map, `DIGITALOCEAN_PRODUCT_PREFIXES` in
`dcpy.lifecycle.stores.models`.

### Local data

| Env var | Default | Effect |
|---|---|---|
| `DCPY_LIFECYCLE_DATA_DIR` | `.lifecycle/` in the working directory | where stages keep their files (plan, build, package, qa, ingest staging) |
| `DCPY_LIFECYCLE_RUNS_DIR` | unset (off) | `dcpy.lifecycle.run_dirs.use(<run key>)` points a process at `<this>/<run key>` instead, for an orchestrator that deletes each run's dir when the run is over |
| `DCPY_LIFECYCLE_CACHE_DIR` | `<data dir>/builds/load` | the datasets builds pull, one `<id>/<version>/` each, reused across builds. Set (or with `DCPY_LIFECYCLE_CACHE_MAX_GIB`, default 3), `dcpy.lifecycle.input_cache` prunes it least recently used first before each load, sparing what the build needs and what another build used in the last `DCPY_LIFECYCLE_CACHE_IN_USE_SECONDS` (default 3600) |
| `DCPY_LIFECYCLE_CACHE_MAX_ENTRY_GIB` | a quarter of the cap | with pruning on, a dataset not yet in the cache is pulled into the run's own folder and, after the load, moved into the cache only if it's no bigger than this; a bigger one is deleted |

### Version catalog

| Env var | Default | Effect |
|---|---|---|
| `DCPY_CATALOG_PG_URL` | unset (off) | Postgres URL of the version catalog (`dcpy.services.catalog`; the `de_apps` database on Azure, see `apps/docker/README.md`). Unset, nothing reads or writes it and everything lists the bucket, as before. |
| `DCPY_CATALOG_STORES` | unset: the store ingest writes to | Comma-separated registry names of the ingest datastores a full refresh sweeps (the Dagster `version_catalog` asset, `catalog refresh`), e.g. `edm.recipes.datasets,do.edm.recipes.datasets` to also cache the read-only store builds still read inputs from. |

The catalog lives in `dcpy-services`, above `dcpy-lifecycle`: lifecycle and connectors don't know
it exists. Callers wire it in:

- **After an ingest**, ingest emits a `DatasetsArchived` event (`dcpy.lifecycle.events`), always.
  dcpy-services registers a handler for it under the `dcpy.lifecycle.event_handlers` entry point
  group; with `DCPY_CATALOG_PG_URL` set, it re-reads what was archived for those datasets and
  updates their rows. So any process with dcpy-services installed and the catalog configured
  writes through, Dagster or GitHub Actions. Without dcpy-services, or with the catalog unset,
  nothing happens. A failing handler only logs a warning; the next full refresh catches up.
- **Build planning** takes an optional `version_index` (`dcpy.lifecycle.builds.version_index`);
  pass `dcpy.services.catalog.version_index.CatalogVersionIndex()` to resolve inputs from
  ingest datastores, one query per input `source`. It answers for any store it has rows for.
  Without one, planning lists the bucket.
- **A full refresh** of a datasets store: `catalog.ingest_versions.refresh_store`, or
  `catalog refresh --store <name>` (repeatable; default `DCPY_CATALOG_STORES`).
- **Mirroring archives into an orchestrator**: `dcpy.lifecycle.dataset_versions.archived_since`
  returns what's archived for some datasets, with a cursor for the next call. dcpy-services
  registers a feed under the `dcpy.lifecycle.archive_feeds` entry point group that answers from
  the catalog's rows first seen since the cursor, every dataset in one query. Without it (or
  with the catalog unset or down), each call lists the store for the next 25 datasets,
  round-robin.
- **Destination and published versions**: `dcpy.lifecycle.destination_versions` answers which
  version of a product's dataset a store has (`latest_versions(store, refs)`), and
  `compare(product, dataset, source_store, dest_store)` whether two stores probably agree
  (`FuzzyVersion`, so `24q2` matches `202406`). A store is a destination's connector (its product
  metadata `type`, e.g. `open_data`, `bytes`) or the published connector. dcpy-services
  registers an index under the `dcpy.lifecycle.destination_version_indexes` entry point group
  that answers from the catalog's `destination` and `published` rows; whatever it can't answer,
  and everything when the catalog is unset or down, is listed live from the connector.
  `scripts/version_compare.py` (Bytes vs Open Data) reads through it.
  - **Refresh**: `catalog.destination_versions.refresh` (nightly, the Dagster
    `destination_versions` asset; by hand `catalog refresh-destinations [--product <name>]`)
    asks each non-storage destination in product metadata, and the published connector for each
    product, for its versions. A store that lists one version (Open Data: what's live) makes it
    latest and keeps earlier ones, not latest, as a history. A store that lists many makes latest
    the version the store itself states, when its connector has `stated_latest_version` (Bytes:
    the page's "Latest Release"), else the newest by the product's `version_scheme`, never the
    one seen last; none is latest if the scheme can't tell. An empty listing (an Open Data description
    without a version) clears latest; a failed one leaves the rows alone.
  - **After a distribute**, a successful push to a connector destination emits
    `DatasetDistributed`; the services handler re-lists that destination and updates its rows.
  - **After a publish**, `builds.run.publish` emits `VersionPublished(store, product, version)`;
    the services handler re-lists that product's published versions.

The catalog is a cache of the stores, keyed by `(domain, store, key, version)`, where `store` is
the connector's registry name. A row counts only if its location is where that connector reads
now (its bucket and root folder). A reader falls back to the bucket for anything it can't answer
exactly, including rows written while the connector pointed at another bucket or root folder and
stores that aren't registered ingest datastores, and for everything when the database is
unreachable, so a stale catalog slows planning down without
changing its lock file. Its schema is the `catalog` migration set (revisions in
`python/services/dcpy/services/catalog/migrations/versions/`); see
[Database migrations](#database-migrations).

Rows by domain: `ingest` (key = dataset, location = its folder); `destination` (key =
`product.dataset.destination_id`, details `product`, `dataset`, `destination_id`, `uid` (the
Socrata four-four), `url`); `published` (key = product, details `product`). An expression index
on those details keys serves the destination lookups.

```bash
python -m dcpy.services catalog show --domain ingest --key dcp_ct2010
# refresh needs the stores registered: use DCP's CLI
python -m dcpy.gde services catalog refresh --store do.edm.recipes.datasets
python -m dcpy.gde services catalog refresh-destinations --product pluto
```

The `dcpy.lifecycle.stores.recipes` functions use the default `AWS_*` client and
`RECIPES_BUCKET_ROOT_FOLDER`, so they only see the `edm.*` recipes, never DigitalOcean's.

### Database migrations

Our apps' Postgres schemas (the version catalog's, so far) are migrated with Alembic, by
`dcpy.services.migrations`. A **migration set** is one schema owned by one package: its
revisions, the env var holding its database URL, and the schema. Each set keeps its own
`alembic_version` table inside its schema and takes its own advisory lock, so sets don't see each
other and nothing goes in `public`. The runner creates the schema only when it's missing, so no
superuser is needed. Revisions are hand-written, `upgrade()` and `downgrade()` with `op.execute`
(or `op.create_table`); there are no SQLAlchemy models and no autogenerate.

A package declares a set under the `dcpy.services.migration_sets` entry point group, named after
the set:

```toml
[project.entry-points."dcpy.services.migration_sets"]
catalog = "dcpy.services.catalog.migrations:MIGRATION_SET"
```

```python
MIGRATION_SET = MigrationSet(
    name="catalog",
    schema="catalog",
    versions_dir=Path(__file__).parent / "versions",   # 0001_<slug>.py, 0002_<slug>.py, ...
    url_env_var="DCPY_CATALOG_PG_URL",
)
```

Alembic is an install extra, not a hard dependency: `dcpy-services[migrations]`. Only
`apps/dagster` (which runs migrations) and the integration tests install it; declaring a set, or
reading the catalog (the QA app), doesn't need it. Every set's applied revision is still tracked
in Postgres, in `<schema>.alembic_version`.

**Add a migration:** `python -m dcpy.services migrations new --set catalog "add a column"`
writes the next revision file; fill in `upgrade()` and a `downgrade()` that undoes it exactly.
Unit tests fail a revision whose `downgrade()` does nothing, and
`apps/dcpy_integration_tests/services/test_migrations.py` runs every set up to head, down to base
and up again against Postgres.

**How it's applied:** in Dagster. The `app_db_schemas_pending` sensor (running by default)
compares each set's revision with its head and launches the `app_db_schemas` asset (partitioned
by set) for those behind, so a deploy's new revisions apply without a manual step. Nothing runs
migrations at container start. Jobs that use a schema check it's at head and fail with "run
app_db_schemas" if not; catalog readers fall back to the bucket meanwhile. See
`apps/docker/README.md` (Database migrations) for rolling back.

```bash
python -m dcpy.services migrations current                 # each set's revision and head
python -m dcpy.services migrations history [--set catalog]
python -m dcpy.services migrations upgrade [--set catalog] [--to <rev>]   # default: every set whose URL is set
python -m dcpy.services migrations downgrade --set catalog --to <rev|base>
```

### Approvals

Publishing a draft records its approval (approver, time, link) in the published version's
`build_metadata.json`; it doesn't require one. Approvals come from the connector named by
`DCPY_APPROVALS_CONNECTOR` (default `approvals`, a `dcpy.lifecycle.approvals.ApprovalSource`).
DCP's (`dcpy.gde.setup()`) reads GitHub: GIS approves a draft by adding the label `approved`
(`GDE_APPROVAL_LABEL` overrides it) to its QA issue, `<product> <version> QA Draft <revision>`.
Listing approvals needs `GHP_TOKEN`. `dcpy lifecycle approvals list` shows them.

## Removed

- **`dcpy.library`** — the old ingest/archive tool, replaced by `dcpy.lifecycle.ingest`. Its
  archives are still in `edm-recipes` and are read like any other. See
  [Archiving through ingest: what to check](./architecture.md#archiving-through-ingest-what-to-check),
  and the [migration record](./library-migration-record.md) for how each dataset was moved and checked.

## Testing

### Product metadata tests

Metadata now lives at the top-level `product-metadata/` directory in this repo (migrated from
the deprecated `NYCPlanning/product-metadata` standalone repo in issue #2436). Tests in
`python/product-metadata/test/` read from it by default — no extra setup is needed.

`PRODUCT_METADATA_REPO_PATH` is optional; it defaults to the in-repo `product-metadata/`
directory. Set it only if you want to point at a different checkout.

Run the tests:
```bash
uv run --no-sync pytest python/product-metadata/test/
```

These validate metadata loading/validation, the override hierarchy
(org → product → dataset → destination), template variable substitution from
`snippets/strings.yml`, destination querying/filtering, and file/column overrides.

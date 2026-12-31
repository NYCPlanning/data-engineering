# dcpy Architecture & Import Flow

Depth companion to [`README.md`](./README.md) (the quick reference). This doc describes the
dependency direction between dcpy's packages and how it's enforced.

> [!NOTE]
> dcpy is split into separate installable packages under `python/*/` (`dcpy-utils`,
> `dcpy-connectors`, …), joined into one [uv workspace](../development.md) and merged into a single
> `dcpy` namespace package at import time. The package-level layering below (utils/geosupport →
> everything else → lifecycle → services, gde) is enforced structurally — each package only declares the dcpy
> packages it actually depends on — not by a separate static-analysis config. See
> [Enforcement](#enforcement) for how that's checked. The finer-grained layers within
> `dcpy-lifecycle` itself (`cli`, `scripts`, `stages`, `lifecycle_base`) remain intended-only
> convention, since they aren't separate installable packages.

## The layered model

dcpy is organized into layers. **A package may import from its own layer or a lower one, never a
higher one.** `dcpy-utils` is a cross-cutting utility layer importable from anywhere. Read
top-to-bottom as "depends on what's below":

```mermaid
flowchart TD
    gde["dcpy-gde — house package: setup(), DCP CLI, connectors"]
    services["dcpy-services — catalog"]
    lifecycle["dcpy-lifecycle — ingest · builds · package · distribute · validate · stores · scripts · cli"]
    connectors["dcpy-connectors"]
    geospatial["dcpy-geospatial"]
    data["dcpy-data"]
    product_metadata["dcpy-product-metadata"]
    geosupport["dcpy-geosupport"]
    utils["dcpy-utils (cross-cutting, importable anywhere)"]

    gde --> services
    gde --> lifecycle
    services --> lifecycle
    lifecycle --> connectors --> product_metadata
    lifecycle --> geospatial --> product_metadata
    lifecycle --> data
    lifecycle --> geosupport
    product_metadata -.-> utils
    connectors -.-> utils
    geospatial -.-> utils
    data -.-> utils
    lifecycle -.-> utils
    services -.-> utils
    gde -.-> utils
```

Each edge above is a real `dependencies` entry in the downstream package's `pyproject.toml` — see
[Enforcement](#enforcement). `dcpy-geosupport` and `dcpy-utils` are the two foundations: neither
declares a dependency on any other dcpy package.

## Packages

| Package | Role |
|---|---|
| **`dcpy-gde`** | The house package: DCP/GDE-specific code and config that isn't library code. `dcpy.gde.setup()`, which registers DCP's connectors, version schemes, ingest groups and build engines in Python (`dcpy.gde.registrations`, with `factories.py` for the composite connectors), DCP's CLI (`python -m dcpy.gde`, the `dcpy` console script: setup, then lifecycle's, connectors', utils' and services' commands), DCP's own connectors (`dcpy.gde.connectors`: `bytes`, `gis`, `open_data_nyc`, `checkbook_nyc`, `usfws_wetlands`, `web_scrapers`), and the capital budget and Geosupport version schemes (`dcpy.gde.versions`). Depends on `dcpy-services`, `dcpy-lifecycle`, `dcpy-connectors`, `dcpy-utils`; nothing in dcpy imports it. Entry points (the CLI, Dagster definitions, de-tools) call its `setup()`. |
| **`dcpy-services`** | Top of the hierarchy — live services on top of lifecycle: the version catalog (`dcpy.services.catalog`, Postgres via `psycopg2`, its migrations as package data, CLI `python -m dcpy.services`). Depends on `dcpy-lifecycle`, `dcpy-connectors`, `dcpy-utils`; nothing below imports it. Lifecycle reaches it only through seams it owns: small protocols callers fill in (`builds.version_index.VersionIndex`, `launch.runs.RunBackend`), events (`dcpy.lifecycle.events.emit`) that installed packages handle through the `dcpy.lifecycle.event_handlers` entry point group, and listings and feeds (`dcpy.lifecycle.version_listings`, `dcpy.lifecycle.archive_feeds`). |
| **`dcpy-lifecycle`** | The lifecycle stages (`ingest`, `builds`, `package`, `distribute`, `validate`), their shared base (`config`, `data_loader`, `product_metadata`, `connector_registry`, and `stores`: lifecycle's own layout in the recipes and publishing buckets — product keys, the builds/drafts/published/plan connectors, `publishing`, `recipes`; and `versions`: version schemes and parsing, with the generic `MajorMinor`, `Date` and `SchoolYear` schemes, more registered by a setup function; and `setup`: which setups ran, and the `DCPY_SETUP_EXTRA` hook), cross-stage `scripts`, and the CLI entrypoints (`dcpy.__main__`, `lifecycle._cli`, `lifecycle._connectors_cli`). May depend on every package except `dcpy-services` and `dcpy-gde`. |
| **`dcpy-connectors`** | Atomic get/push to external systems (`registry`, `s3`, `web`, `socrata`, `esri`, `sftp`, `filesystem`, `hybrid_pathed_storage`, `ingest_datastore`, …). Nothing DCP-specific in its layout: lifecycle's stores are in `dcpy.lifecycle.stores`, DCP's own connectors in `dcpy-gde`. `socrata.publish` still reads DCP's product-metadata shape. Depends on `dcpy-product-metadata`, `dcpy-utils`. |
| **`dcpy-geospatial`** | Geospatial format conversion/comparison helpers. Depends on `dcpy-product-metadata`, `dcpy-utils`. |
| **`dcpy-data`** | Dataset comparison and data helpers (e.g. `dcpy.data.compare`). Depends on `dcpy-utils`. |
| **`dcpy-product-metadata`** | Product/dataset metadata models, readers, writers. Depends on `dcpy-utils`. |
| **`dcpy-geosupport`** | Geosupport bindings / geocoding. No dcpy dependencies. |
| **`dcpy-utils`** | Pure, atomic utilities, plus `dcpy.configuration` (central runtime configuration). No dcpy dependencies, and no notion of versions: below lifecycle a version is an opaque string. |

Today `dcpy-utils` and `dcpy-geosupport` depend on **no other dcpy package** — the two foundations
hold.

Within `dcpy-lifecycle` itself, `cli → scripts → stages → lifecycle_base` is still a meaningful
internal layering (a stage shouldn't reach into another stage; `scripts` is for code shared across
stages) — but it's convention only, not a separately installable package, so nothing prunes an
import between them the way [Enforcement](#enforcement) does at the package level.

### Lifecycle stages

- **`ingest`** — extract, normalize, and archive source data to `edm-recipes`, in stages (see
  [Ingest's stages](#ingests-stages)): plan (resolve the template and its version) → extract
  (download, archive raw) → transform (convert to parquet, process, archive each dataset).
  Replaces `library`.
- **`builds`** — *prepares* a build: "plans" it from a product's
  [`recipe.yml`](../../products/green_fast_track/recipe.yml) and loads source datasets into the
  build Postgres DB. The transforms themselves run in the product folders (bash/sql/dbt); lifecycle
  code resumes afterward: export, then the package stage (see [Packaging](#packaging)).
- **`package`** — bundles a build's outputs and metadata (annotations, attachments) for distribution.
- **`distribute`** — pushes exports to external destinations (mainly Socrata/OpenData).
- **`validate`** — quality checks.

`scripts` sits above the stages for cross-stage glue; prefer it for code shared across stages.

### File metadata

Stamp Esri metadata on a file geodatabase layer when the build writes it: a recipe's `package`
section stamps the files it matches in product metadata (see [Packaging](#packaging)), passing
it as the layer's `DOCUMENTATION`.

`dcpy.geospatial.gdb.fgdb.write_metadata` (and `dcpy lifecycle package esri write_metadata`) can
stamp an existing gdb, but OpenFileGDB only takes `DOCUMENTATION` when a layer is created, so it
rewrites every layer. That drops field aliases, and it refuses gdbs with curved geometry, which
GDAL can't always read back correctly (see
[Holes read as parts](../../products/cscl/docs/architecture.md#curved-geometry-load-to-package)).

### Packaging

A build's package stage makes each dataset(-variant)'s package from the build's parquet (see
[apps/dagster/SPEC.md](../../apps/dagster/SPEC.md), Distribution > Package). Two recipe sections:

```yaml
exports:
  crs: EPSG:2263  # stamped on geometry that carries none
  # build tables -> the build output's parquet/<name>.parquet (GeoParquet when spatial)
  tables:
  - templatedb                       # kept by name
  - {table: int__lion, as: lion}     # renamed
  - {table: templatedb, as: templatedb_points, geometry_type: points}  # one geometry family
  - {table: counts, order_by: borough}
  - {table: export_pluto, as: dof, columns: [bbl::bigint AS bbl, council], keep_types: true}

package:
  metadata_product: template  # default: the recipe's product
  defaults:                   # zip, crs, encoding, layer_options, eof_marker, attachment
    layer_options: {XYSCALE: "10000"}
  files:
  - {dataset: template, input: templatedb, format: parquet}
  - {dataset: template, input: templatedb, format: csv, zip: true}  # templatedb.csv.zip
  - {dataset: template, input: templatedb_points, format: shapefile,
     filename: templatedb_points.shp.zip}
  - dataset: [lion, lion_wi]  # one file in several datasets
    format: fgdb
    filename: lion.gdb.zip
    layers: [lion, {input: altnames, name: lion_altnames, layer_options: {...}}]
  - {dataset: lion, input: lion_dat, format: dat, layout: seeds/lion_dat.csv, eof_marker: true}
  - {dataset: template, input: source_data_versions.csv, format: copy}
  - {dataset: template, input: templatedb.csv, format: copy, file_id: primary_csv,
     filename: "templatedb_{{ version }}.csv"}  # the build's version
  - {dataset: tables, input: tables/, format: copy}                    # a folder's files
  - {dataset: tables, input: "summaries/*.csv", format: copy, folder: summaries}  # a glob's
  - {dataset: template, module: package.py:readme, input: counts, custom: {...}}
```

- **Tables**: `exports.tables` (`dcpy.lifecycle.builds.tables`) reads from the build's engine,
  a `dcpy.utils.engines.Engine`: `relation`, `table_exists`, `geometry_columns`,
  `read_geodataframe`, `query_to_parquet` and `cast_double`, implemented by both
  `PostgresClient` and `DuckDBClient`. Lifecycle gets it by name from its engine registry
  (`dcpy.lifecycle.builds.engine`, filled by `dcpy.gde.setup()`; see
  [Build engines](./README.md#build-engines)); `tables` never asks which it has. Options: `as`, `geom_column` (default: the table's one
  geometry column), `geometry_type` (`points`/`polygons`/`lines`), `where` and `order_by`
  (SQL for the rows and their order, e.g. one borough's file), `columns` (a select list; it
  has geometry only when `geom_column` names it), `arcs`, `keep_types` (below). Within a
  geometry family a file holds one type (Polygon + MultiPolygon becomes MultiPolygon). A table
  with a `<table>_arcs` companion (what `load_engine: curves` loads) also writes
  `<name>.arcs.parquet`, its arcs; `arcs:` names other relations. The parquet is left out of
  `exports.zip_name`'s zip. `load_engine: curves` loads into Postgres too, reading each layer
  whole (fine for template's small curved input; large ones, CSCL's, build on DuckDB).
  `keep_types: true` streams the table (`query_to_typed_parquet`, Postgres only so far) with
  each column's declared type: int2/4/8 as int16/32/64, numeric(p, s) as decimals, and
  varchar(n)'s and numeric(p, 0)'s widths and NOT NULL as Arrow field metadata GDAL reads
  (`GDAL:OGR:width`). Shapefiles and FGDBs packaged from it get the fields an ogr2ogr export of
  the table gets (`Integer64 (10.0)`, `Real (21.7)`, `String (39.0)`, ...), and csvs its
  decimals as Postgres prints them (not floats: `0.0`, where Postgres prints `0`). PLUTO's `recipe-lifecycle-export.yml` uses it. Without it,
  spatial tables go through a GeoDataFrame (numerics as floats, the whole table in memory).
- **Files**: each entry is one file in `package/{dataset}/dataset_files/` (or `attachments/`),
  for each dataset it names. `input`/`inputs` are `exports.tables` names; for `copy`, a path in
  the build output. Formats: `parquet` (as exported), `csv` (written by DuckDB, geometry as WKT,
  or `geometry_text: ewkb` for hex EWKB as Postgres prints it; `header: false`,
  `line_endings: crlf`), `shapefile` (UTF-8 with a `.cpg`, or
  `encoding: ascii`; `zip_folder` puts the parts in a folder of the zip; `field_names: fgdb`
  names fields as ArcGIS exports an FGDB layer), `fgdb` (`inputs`, or `layers` to rename; many to
  one), `dat` (fixed width from a `layout` CSV in the product directory, in the
  `text_formatting` seed format; without one, the table's one text column line by line; CRLF
  unless `line_endings: lf`; `eof_marker` ends it with 0x1A), `copy`. Filenames default from
  the input: `<input>.csv`, `<input>.shp.zip`, `<input>.gdb.zip`, ...; `zip: true` zips a
  parquet, csv, dat or copied file into `<filename>.zip`, and `archive: <name>.zip` writes it
  into one zip with the dataset's other entries naming it (matched to product metadata only by
  `file_id`). A table with arcs is re-curved for
  `fgdb` and written linear for everything else. `crs` applies to a shapefile or FGDB whose
  parquet declares none. A `filename` may use `{{ version }}`: planning renders it with the
  build's version, resolved first when the recipe sets none, so the lock file has the name.
- **Folder or glob copy**: a `copy` input ending in `/` copies every file in that folder of the
  build output, and a glob (`*`, `?`, `[`; `**` for any depth) every file it matches, each
  keeping its path below the folder (for a glob, below its last folder without wildcards), under
  `dataset_files/` (or `attachments/`) and `folder:` if set. Its files keep their names (no
  `filename`, `file_id`, `zip` or `archive`); none found fails the stage. edde copies its
  category folders this way.
- **Module**: `module: <file>.py[:function]` (default function `package`), in the product
  directory, for what nothing declarative covers: `package(inputs, output, entry)`, with the build
  output folder, the dataset's package folder, and the recipe entry; called once per dataset.
- **Product metadata** (optional): an entry is matched when the product lists the dataset, by its
  `file_id`, else by the one file whose `filename` is the entry's. A matched shapefile gets its
  `.shp.xml`, each layer of a matched FGDB its Esri documentation (`DOCUMENTATION`; a layer naming
  `metadata_dataset` is stamped from that dataset's file instead, for an FGDB of many datasets'
  layers), and a matched
  `is_metadata` file goes to `attachments/`. A dataset product metadata lists also gets its OTI
  data dictionaries (`oti_data_dictionary` files) and `packaged_metadata.yml`. No match: packaged
  unstamped. Product metadata is read when the stage runs, so the package has it as of the build,
  rendered with the build's version (`{{ version }}`, which versioned product-metadata filenames
  like developments' use).
- **Where distribute finds a file**: `packaged_metadata.yml` records the path of every file the
  stage matched (and the data dictionaries) under `custom.package_files: {file_id: path}`.
  Distribute, package validation and the Open Data connector look a file up there by `file_id`
  (`dcpy.lifecycle.package_layout.file_path`), so an entry can keep a name of its own (CSCL's
  `nyclion_26d.zip` for `lion_gdb`, `nyclion.gdb.zip` in product metadata). A file it doesn't
  record, or a package made from BYTES, is at its product-metadata filename.
- **Zips are the recipe's**: product metadata has no `assembly`. A destination names
  product-metadata files; a zip one gets is a file the package section makes (`zip:` or
  `archive:`), listed in product metadata like any other. Packaging from BYTES takes a file BYTES
  serves inside a zip out of it, as its BYTES destination entry says (`unzip: <member>` or
  `shapefile_layer: <layer>`, with `file_id` naming BYTES's file; `dcpy.lifecycle.destination_files`).
- **Derived recipes**: a recipe with `base_recipe` (pluto's `recipe-minor.yml`) and no `package`
  section packages as its base; a `package` section of its own replaces the base's whole.
- **Stale files**: a `copy` entry packages whatever the build output has. The cpdb, developments
  and facilities scripts don't clear `output/` before writing, so a local build can package a
  file an earlier run left; builds on the runner start without one. The transform stage doesn't
  clear it for them (a product's scripts may expect what's there); clear it locally.

The stage is `dcpy.lifecycle.builds.packaging`, run by `run.package` (the Dagster build job's
`package` op) and `builds export package`. A recipe with a `package` section gets stage dirs
(`build/`, `package/`, `qa/`). Stage commands under `stage_config: builds.package` run after it;
the QA stage first checks every FGDB layer it stamped against the layer's fields
(`qa.gdb_metadata_drift`). products/template's recipe uses every format,
including curves: its `template_curves` input (a tiny checked-in FGDB of circular arcs) is
packaged re-curved in an FGDB beside a plain layer and linear in shapefiles, in two variants
(`template_curves`, `template_curves_linear`), stamped from its product metadata
(`python/lifecycle/test/builds/test_template_curves.py` runs it on DuckDB).

### Launching runs

`dcpy.lifecycle.launch` launches a job's request, whatever runs the jobs: it validates the request,
tags the run (`request_hash`, `product` or `template`, `config=custom`), and returns the queued or
running run of an identical request instead of starting another. The runs themselves go through a
`RunBackend` (`dcpy.lifecycle.launch.runs`): a protocol lifecycle owns, with a backend-neutral
`Run` (status `queued`/`running`/`succeeded`/`failed`/`canceled`, and the step a running run is on).
A house package registers the backend in its setup with `register_backend`, a factory so setup
makes no calls; launchers get it with `get_backend`, which says so when none is registered. DCP's
is the Dagster GraphQL client in `dcpy.gde.dagster` (`DAGSTER_URL`, `DAGSTER_PUBLIC_URL`),
registered by `dcpy.gde.setup()`. Lifecycle never names the orchestrator:
`python/lifecycle/test/test_package_boundary.py` checks.

### Build config

A recipe's `config:` section declares flags a build can override: per key a `type` (`bool`,
`int`, `float`, `str`, or `choice` with `options`), a `default`, and a one-line `description`. A
float's default is written as a float (`1.0`, not `1`); an override may be an int (`2` becomes
`2.0`). A `base_recipe`'s keys merge in, the child's winning. Planning resolves defaults plus
overrides (an unknown key or a wrong type raises) into the lock file's `resolved_config`, which
`build_metadata.json` carries too. The build's commands get it as JSON in `DBT_VARS`; pass it on
with `dbt run --vars "$DBT_VARS"`.

A launch's overrides are `BuildRequest.config`. Launchers check them against the recipe when
it's there to read, and tag a run with non-default values `config=custom`. The request hash
drops values equal to their default when the recipe is there, so `{}` and a spelled-out default
dedupe. On the command line: `--config key=value` (repeatable) on `builds plan recipe` and
`launch run build`.

dbt_project.yml keeps its `vars:` defaults so a plain `dbt run` works. Planning fails if a
declared key's default differs from its dbt var, in type or value. dbt vars the recipe doesn't
declare are ignored. See `dcpy.lifecycle.builds.recipe_config`.

### A build's stages

`dcpy.lifecycle.builds.run` runs a build one stage at a time, so an orchestrator can run each as
its own step (the Dagster `build` job: one op per call). A stage's output is a location
(`dcpy.lifecycle.stores.locations.Location`: a builds store connector, by registry name, and the
key `{product}/{build id}/{stage}/`). A stage takes the locations it reads, pulls them, ends by
pushing its own output there, and returns a receipt naming the location it wrote; the next stage
is handed that location. Nothing is uploaded afterwards.

```python
planned = run.plan(BuildRequest(product="template"))   # plan/: the lock file
loaded = run.load(planned.location)                    # the build's schema / DuckDB file
built = run.transform(planned.location, loaded)        # build/: the transform's output
packaged = run.package(built.location)                 # package/{dataset}/
qaed = run.qa(built.location, packaged.location)       # qa/
```

- **Receipts.** `Planned` (the plan location, version, schema, build database, custom config),
  `Loaded` (engine, schema, database or DuckDB file, the load result), `Built` (the build
  location and its `build_metadata.json`), `Packaged` (one location per dataset), `QAed`.
  Load's output is tables in the build engine, not a folder: its receipt says where, and
  transform records it in `build_metadata.json` (`load_result`).
- **Nothing to do is an empty output.** A recipe without a `package` section or QA commands
  gets an empty location (nothing pushed; pulling it gives an empty folder) and a receipt
  saying why.
- **Pulls are free on one machine.** The builds connector (`stores.connectors`, `push_stage`
  / `pull_stage`) keeps a local cache in the lifecycle data dir (`store_cache/`): a push
  hard-links the pushed files there (copies across filesystems), and a pull of a key that isn't
  cached downloads it there. A pulled folder is read-only; a pushed file mustn't be rewritten in
  place. Under Dagster the data dir is the run's, so the cache goes with the run.
- **Environment and working directory** are set only inside the stages that run the product's
  commands (load, transform, package, QA), and put back after: the recipe's env, `DBT_VARS`,
  the build's schema and output folder, and `BUILD_ENGINE_DB`, the product's build database.
  That comes from `dcpy.lifecycle.builds.engine.build_databases`, which a house package
  registers (DCP's: `postgres_schemas.yml`, by `dcpy.gde.setup()`); plan fails a product
  missing one, or a recipe that sets `BUILD_ENGINE_DB` itself. Without one registered, the
  environment's `BUILD_ENGINE_DB` is used.
- The product's commands still work in the build's local folder (the lock file is copied there
  from the pulled plan when it isn't already), since load writes the DuckDB file and
  `source_data_versions.csv` beside it.

### Building from a build

`run.from_build(request)` stands in for plan, load and transform: it pulls the earlier build's
`build/` and returns a new build's `Built`, which package and QA take as usual.

```python
built = run.from_build(BuildRequest(product="template", from_build="20261223T0930-24Q3"))
packaged = run.package(built.location)
```

- `BuildRequest.from_build` names the earlier build by id; the request's version is that
  build's, and it takes no config. A missing or failed build raises
  (`artifacts.builds.build_location`).
- The new build gets a new build id (same version). Its lock file, pushed to its `plan/`, is the
  earlier one's, which made the output (version, inputs, config, env, exports), with the current
  recipe's `package` and `stage_config` (`plan.plan_from_build`): packaging and QA run with the
  current recipe, code and product metadata. A package entry naming a table the earlier build
  didn't export fails there.
- Its `build/` is the earlier build's files, linked from the pulled copy, with that lock file and
  a `build_metadata.json` carrying the earlier one's load and dbt results and `from_build`: the
  new build is whole on its own, so promote copies it like any other.
- The Dagster `build` job takes the request's `from_build` branch (apps/dagster/builds/jobs.py):
  plan, load and transform are skipped.

### Products made elsewhere

Products another team makes and hands over (MIH areas and zoning, drawn by GIS) are ordinary
builds (`dcpy.lifecycle.builds.handed_over`):

- `recipe.yml`'s one input is named after the product: its files, laid out
  `{dataset}/{filename}` with product metadata's filenames. For now every one reads BYTES
  (`source: bytes.products`, a `destination_files.ProductFilesConnector`: each dataset's files at
  its `bytes` destination). An upload to us would be `source: edm.private`,
  `<product>/<version>/` in the inbox, and the `inbox_uploads` sensor (Dagster) builds each
  version uploaded.
- **Launch with the version**, e.g. `20261031` for MIH's `nycmih_20261031.zip`:
  `version_strategy: {pin_to_source_dataset: <product>}` makes the input take the build's
  version. BYTES states its versions as e.g. "october 2026", which no version scheme parses, so
  a launch without one fails planning.
- The transform is `dcpy.lifecycle.builds.handed_over:copy_inputs`, which copies the input's
  files into the build output as they are; the `package` section copies each product-metadata
  file into its dataset's package, by `file_id`.
- `dcpy lifecycle builds handed-over recipe --source bytes.products --destination bytes
  <product>` writes the recipe from product metadata (`--source` points it elsewhere).
  Products without working files on BYTES (census_equivalency_tract_table,
  designated_areas_m_districts_appendix_j, directory_of_land_use_application_fees,
  zoning_map_index) have no recipe yet.

### Publishing without review

A recipe can publish its builds without a draft or an approval:

```yaml
publish:
  review: false
```

After package and QA, `run.publish_build(build)` publishes the whole build, as a draft would
be, with the handover as its approval: whoever uploaded the inputs, where their store records it
(an `uploader` on the files), else the inputs' sources, and each input's source and version as
its link. Any recipe can say it, whatever its transform: a product made elsewhere packaged as it
is, or one lightly transformed first. Published versions are immutable: `is_patch` publishes the
next patch of a version already published, which is what the Dagster build job's
`publish_build` op does. A reviewed recipe's build is refused: promote it.

### Ingest's stages

`dcpy.lifecycle.ingest.run` runs an ingest one stage at a time, as builds do, so an orchestrator
can run each as its own step (the Dagster `ingest` job: one op per call). A stage's output is a
location (`dcpy.lifecycle.ingest.locations.ArchiveLocation`: an ingest datastore, by registry
name, and `{id}/{version}/` in it), with its receipt, `config.json`, beside it. A stage takes the
receipts before it, pulls what it reads, pushes its own output, and returns a receipt naming
what it wrote.

```python
request = IngestRequest(template="dpr_parksproperties", push=True)
planned = run.plan(request)                      # the template, resolved; writes nothing
extracted = run.extract(planned)                 # raw store: {template}/{run timestamp}/
transformed = run.transform(planned, extracted)  # datasets store: {dataset}/{version}/, each
transformed = run.ingest(request)                # or all three
```

- **Receipts.** `Planned` (the request, the resolved template, each dataset's declared version
  scheme, whether it's a child, and the archived versions when there's nothing to do),
  `Extracted` (the raw location and the datasource's `config.json`), `Transformed` (one location
  per dataset, their `config.json`s, and what this run pushed). All are JSON, so ops pass them.
- **Stores.** Extract pushes to the raw store (`DCPY_INGEST_RAW_CONNECTOR`), transform to the
  datasets store (`DCPY_INGEST_DATASETS_CONNECTOR`). Same keys and files as before: the file and
  its `config.json`.
- **Nothing to do is an empty output.** With `push` and no `overwrite`, plan checks whether every
  dataset has the resolved version archived already; if so its receipt names those locations,
  extract returns an empty location without downloading, and transform returns the archived
  locations, its note saying `already archived`. A version outside a declared scheme fails at
  plan. Without a version up front, transform finds out: the same data is skipped, different
  data raises `FileExistsError`, and `overwrite` replaces it.
- **Events.** Transform emits `DatasetsArchived` for what it pushed, so the catalog writes
  through, as before.
- **Not pushing.** A request with `push` off archives nothing: each stage leaves its output in
  its own folder, and its location names that folder instead of a connector.
- **Staging.** Each stage works in a new folder of its own under the lifecycle data dir
  (`ingest/staging/<stage>-<id>/`), read when the stage runs, so under Dagster it's the run's dir
  and goes with the run. Nothing in an op decides or cleans it.
- **Pulls are free on one machine.** A push hard-links the pushed files into
  `store_cache/<connector>/<id>/<version>/` in the data dir, so transform's pull of what extract
  pushed reads nothing from the store; a pull of something not cached downloads it there.
  Transform reads the raw file through a link in its own folder, since reading can unpack beside it.
- `run.process_archived_datasource(request, timestamp=...)` transforms a raw archive again: it's
  transform, handed that archive's location.

### Archiving through ingest: what to check

Library's archives are still in `edm-recipes`, and plenty of consumers read them at pinned versions.
Archiving an ingest version that becomes a dataset's freshest, over a library archive, changes
what consumers load, so compare the two before archiving. These came up repeatedly in the library migration:

- **Geometry column names.** Library's parquet named the column `geometry` and its pg_dump
  `wkb_geometry`. Ingest emits `geom` for most sources, but a parquet or GeoJSON source can keep its
  own name. A consumer that doesn't pin `file_type` loads the pg_dump, so compare against
  `wkb_geometry`. Find consumers by reading each join, not by grepping for the dataset name: the
  geometry reference can sit several lines above the join that brings the table in. green_fast_track
  maps names per dataset in `macros/dcp_geom_column.sql`.
- **Multi-part geometry.** Library wrote every polygon as multi-part. Shapefile, GeoJSON, and
  ArcGIS sources read through ingest come out as a mix of Polygon and MultiPolygon, and some
  consumers filter on `ST_MultiPolygon`. Add the `multi` processing step.
- **pandas and ogr2ogr read csvs differently.** pandas reads `NA`, `N/A`, and `n/a` as null by
  default, which nulls real values like `'N/A'`: set `keep_default_na: false` and `na_values: [""]`.
  It dedupes a repeated header as `name.1` where ogr2ogr wrote `name2`. Library also read numbers as
  floats, so a column with blanks came out as `25.0`. Read with `dtype: str` and cast in the product.
- **Re-archiving a version.** Re-ingesting a version that's already archived exits before
  downloading when the version is known up front (given, or reported by the source). Otherwise
  it skips if the data matches and raises `FileExistsError` if it doesn't, or if the existing
  archive is library's.
  `--overwrite --version <version>` replaces it, moving a library archive to `<version>_library/`
  first. Builds pick a file type from the version's folder, and `RECIPE_FILE_TYPE_PREFERENCE` puts
  pg_dump ahead of parquet, so a library `.sql` left beside a new parquet would win.

## Import rules

```python
# ✅ Allowed
from dcpy.utils import ...              # importable from any package
from dcpy.product_metadata import ...   # from dcpy-connectors, dcpy-geospatial, dcpy-lifecycle, ...
from dcpy.lifecycle.scripts import ...  # from within dcpy-lifecycle itself only

# ❌ Not allowed
from dcpy.lifecycle import ...   # from dcpy-utils, dcpy-connectors, etc. — not a declared dependency
from dcpy.connectors import ...  # from dcpy-utils, dcpy-data, etc. — not a declared dependency
```

An import that crosses one of these boundaries isn't just against convention — see
[Enforcement](#enforcement) below for why it fails outright once a package is synced on its own.

## Per-package `models.py`

There's no single foundational `dcpy.models` package. Every package keeps its own `models.py`
(`lifecycle.builds.models`, `lifecycle.ingest.models`, `lifecycle.stores.models`,
`utils.models`, …), and that's the accepted design — not a gap to close. Most of these stay inside
their own package.

## Enforcement

Each package declares the dcpy packages it actually depends on in its own `pyproject.toml`
(`[project].dependencies`), and that declaration is what's enforced — not a separate lint config.
`uv sync --package dcpy-X` installs only `X` and its declared dependencies into the shared venv,
pruning everything else; an import that reaches outside that set then fails with
`ModuleNotFoundError` at test collection time, not just a warning.

Each package also carries a `test/test_package_boundary.py` that asserts the packages above it in
the hierarchy raise `ImportError` when the package is synced in isolation — e.g.
[`python/connectors/test/test_package_boundary.py`](../../python/connectors/test/test_package_boundary.py)
asserts `dcpy-connectors` cannot import `dcpy.lifecycle`.

### Running it yourself

```bash
bash/run_isolated_tests.sh
```

This mirrors the `pytest_dcpy` job in
[`test_helper.yml`](../../.github/workflows/test_helper.yml): it syncs each `python/*/` package on
its own (`uv sync --package dcpy-<name>`) and runs that package's tests against the pruned venv, so
a test can only pass by importing a sibling package if that package is a real, declared dependency.
See [testing.md](../testing.md) for the full CI breakdown.

**When to run it:** before opening or updating a PR that adds or moves imports under
`python/*/dcpy/`. A boundary violation shows up as a collection failure for the offending
package's tests — fix the import, or — if it's a deliberate, agreed boundary change — add the
dependency to that package's `pyproject.toml` rather than working around the missing import.

## Known deviations (to review)

No package imports upward: each package's `test_package_boundary.py` passes in an isolated sync.
One gap remains, an undeclared *third-party* dependency, carved out of the isolated run:

| Theme | Where | Likely disposition |
|---|---|---|
| `dcpy-utils` has an undeclared runtime dependency on `geopandas` | `dcpy.utils.postgres` imports `geopandas`, which isn't declared in `dcpy-utils`'s `pyproject.toml` — declaring it would drag GDAL into every consumer | Needs an actual decision (lazy import? move the geospatial bits out of `dcpy-utils`?); `python/utils/test/test_postgres.py` is excluded from the isolated run in the meantime. |

Run `bash/run_isolated_tests.sh` for the authoritative, current list.

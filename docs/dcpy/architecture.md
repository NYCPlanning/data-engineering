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
| **`dcpy-gde`** | The house package: DCP/GDE-specific code and config that isn't library code. `dcpy.gde.setup()`, which registers DCP's connectors, version schemes and ingest groups in Python (`dcpy.gde.registrations`, with `factories.py` for the composite connectors), DCP's CLI (`python -m dcpy.gde`, the `dcpy` console script: setup, then lifecycle's, connectors', utils' and services' commands), DCP's own connectors (`dcpy.gde.connectors`: `bytes`, `gis`, `open_data_nyc`, `checkbook_nyc`, `usfws_wetlands`, `web_scrapers`), and the capital budget and Geosupport version schemes (`dcpy.gde.versions`). Depends on `dcpy-services`, `dcpy-lifecycle`, `dcpy-connectors`, `dcpy-utils`; nothing in dcpy imports it. Entry points (the CLI, Dagster definitions, de-tools) call its `setup()`. |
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

- **`ingest`** — extract, normalize, and archive source data to `edm-recipes`. `run.py` drives the
  template→archive flow: resolve version → download raw → archive → convert to parquet →
  preprocess/reproject → archive processed. Replaces `library`.
- **`builds`** — *prepares* a build: "plans" it from a product's
  [`recipe.yml`](../../products/green_fast_track/recipe.yml) and loads source datasets into the
  build Postgres DB. The transforms themselves run in the product folders (bash/sql/dbt); lifecycle
  code resumes afterward.
- **`package`** — bundles a build's outputs and metadata (annotations, attachments) for distribution.
- **`distribute`** — pushes exports to external destinations (mainly Socrata/OpenData).
- **`validate`** — quality checks.

`scripts` sits above the stages for cross-stage glue; prefer it for code shared across stages.

### File metadata

Stamp Esri metadata on a file geodatabase layer when the build writes it: name the layer's
product-metadata dataset in `custom.product_metadata` on the recipe's gdb export, and packaging
passes it as the layer's `DOCUMENTATION`.

`dcpy.geospatial.gdb.fgdb.write_metadata` (and `dcpy lifecycle package esri write_metadata`) can
stamp an existing gdb, but OpenFileGDB only takes `DOCUMENTATION` when a layer is created, so it
rewrites every layer. That drops field aliases, and it refuses gdbs with curved geometry, which
GDAL can't always read back correctly (see
[Holes read as parts](../../products/cscl/docs/architecture.md#curved-geometry-load-to-package)).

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

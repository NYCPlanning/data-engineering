# Data Engineering Glossary

Definitions for terms and concepts used across Data Engineering products and pipelines.

## Data Engineering

### Core concepts

**Product**: A product is a body of work the team builds and maintains under `products/<name>/`, carrying data through the Ingest → Build → Draft → QA → Publish pipeline to public distribution. See **Recipe** for how a product declares its inputs and outputs.

**Dataset**: A dataset is a single named, versioned unit of data — either a source dataset consumed as input to a build, or a product's exported output in a given format. It's the unit that **Ingest**, `recipes`, and a product's `recipe.yml` all operate on.

**Version**: A version is the identifier attached to a dataset or a data product **Release** (e.g. `20240105`, `24Q3`). Ingest archives a new version of a source dataset each time it changes; a product's own `version` in its `recipe.yml` identifies a specific release of that product.

**Freshest**: The freshest version of a dataset is its highest version by version order: how the registered version schemes (`dcpy.lifecycle.versions`; DCP's are registered by `dcpy.gde.setup()`) sort its versions. It's what builds use: a recipe input with no version, or `version: freshest`, is pinned to the freshest version in the lock file. It chooses only among eligible versions: versions no scheme parses are skipped with a warning, and so are versions in a different scheme from the one the dataset's ingest template declares (`version_scheme:`) or, without one, from its most recently archived parseable version. Planning fails only when no version is eligible. Computed from what's archived (a listing, or the version catalog); there's no `freshest/` folder.

**Latest**: The latest version of a dataset is the eligible one (see **Freshest**) most recently archived, by archive time (the run timestamp in its `config.json`, then its date-created metadata, then its last-modified time). Re-archiving an older version makes it latest, so latest is for QA and debugging, never for builds: a recipe that asks for `latest` is refused. There are no `latest/` folders; DigitalOcean's old ones are ignored.

**Release**: A release is a product's output once it has been published and distributed to its configured **Destination**(s) — the outcome of the **Publish** stage.

**Freshness check**: A freshness check is a manual judgment call on whether a source dataset is recent enough to use in a **Release**.

**Destination**: A destination is a named target a product's output is distributed to (e.g. a specific Socrata dataset, an Open Data endpoint) — declared in `recipe.yml` under `distribution.destination_ids` and configured in that product's metadata.

**Recipe**: A recipe is a product's `recipe.yml` — it declares the product's input datasets and versions, the build stage's commands and destination, its exported file formats, and its distribution destinations, and is read by `dcpy.lifecycle.builds` to plan and run a build. Not to be confused with `recipes`, the S3 store: a recipe is a per-product config file, while `recipes` is where the datasets it references are archived.

**Product metadata**: Product metadata is a product's dataset specifications (`metadata.yml`), living under `product-metadata/products/<name>/` in this repo — it describes destinations, columns, and overrides for distribution.

### Pipeline stages

**Ingest**: Ingest is the pipeline stage that extracts a source dataset (from an API or file) and archives it to `recipes`, versioned. Implemented in `dcpy.lifecycle.ingest`.

**Ingest template**: An ingest template is a YAML spec under `ingest_templates/` describing how to fetch and archive a given source dataset — what the Ingest stage runs against.

**Build**: A build is the pipeline stage that loads a product's archived source datasets from `recipes` into Postgres (the build engine) and runs its dbt/SQL transforms. Implemented in `dcpy.lifecycle.builds`.

**Draft**: A draft is the pipeline stage that promotes a build's output to a `draft` folder in `products` and runs automated **QA checks**. Roughly corresponds to `dcpy.lifecycle.package`, which bundles a build's outputs and metadata for distribution.

**QA**: QA is the pipeline stage where domain experts and the GIS team review a product's draft output; issues found here send it back for rebuild. Not to be confused with **QA checks** (automated, run earlier) or the **`qaqc` app** (a tool used during this stage).

**QA checks**: QA checks are the automated checks run during the **Draft** stage, before a product's output reaches human **QA** review. Implemented in `dcpy.lifecycle.validate`.

**`qaqc` app**: The `qaqc` app is a Streamlit app (`apps/`, served at `/qaqc`) providing product comparison pages for PLUTO, DevDB, FacDB, and others — used to support the **QA** review stage.

**Publish**: Publish is the pipeline stage that promotes an approved draft to a product's configured **Destination**(s), producing a **Release**. Implemented in `dcpy.lifecycle.distribute`.

### Infrastructure

**`dcpy`**: `dcpy` is the team's internal, product-agnostic Python package — utilities, connectors, and the `lifecycle` code that orchestrates a product from source to distribution.

**`recipes`**: `recipes` (`RECIPES_BUCKET`) is the team's data lake / long-term store (Azure Blob, through an S3 gateway). All ingested source datasets are versioned here, under `ingest/`, and never deleted; it supplies almost all source data for builds. Files other teams hand over sit in its `inbox/`. On DigitalOcean it was `edm-recipes`.

**Build engine**: The build engine is a Postgres server used as the build/transform engine (not for persistence) — a build loads source data into it, runs transforms, then exports results back to `products`. On DigitalOcean it was the `edm-data` cluster.

**`products`**: `products` (`PUBLISHING_BUCKET`) holds the full product "package" (multiple datasets, multiple formats) per version: drafts and published versions. Builds go in their own bucket, `builds` (`BUILDS_BUCKET`), and are deleted after 90 days. On DigitalOcean both were `edm-publishing`, builds under `builds/`.

## See also

- [Geosupport UPG Glossary](https://nycplanning.github.io/Geosupport-UPG/appendices/glossary/) — terminology from the Geosupport User Programming Guide (UPG)

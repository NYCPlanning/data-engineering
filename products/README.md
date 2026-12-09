# Products

Each folder here is one data product. See the [repo README](../README.md) for the pipeline every product follows.

## Build standards

The build standards are the features we want every product build to have.
They change as we adopt new tools, so a product that met them last year may not today.
The table below shows where each product stands.

| Column | Meets the standard when |
|---|---|
| dbt | All transform SQL is dbt models (`full`). `partial` means some SQL still runs outside dbt. `scaffold` means a dbt project with no models. |
| database | The build runs in DuckDB. |
| exports in recipe | `recipe.yml` declares the build's exports. |
| lifecycle steps | The build workflow loads, builds, exports, and uploads through `dcpy lifecycle builds` commands pointed at the recipe lock file (`all`). Otherwise it lists the steps that do. |
| data_issues.md | The product records known data issues in `data_issues.md`. |

The table is generated from the repo, so don't edit it by hand.
Run `uv run admin/ops/build_standards.py write` to update it.

<!-- build-standards:start -->
| product | dbt | database | exports in recipe | lifecycle steps | data_issues.md |
|---|---|---|---|---|---|
| cbbr | partial | postgres | - | load | - |
| cdbg | full | postgres | - | load | - |
| ceqr | partial | postgres | - | load | - |
| colp | scaffold | postgres | - | load | - |
| cpdb | partial | postgres | - | load | - |
| cscl | full | duckdb | y | load, build, export | - |
| developments | scaffold | postgres | - | load | y |
| edde | - | file | - | load, build, upload | - |
| facilities | partial | postgres | - | load | y |
| factfinder | - | - | - | none | - |
| green_fast_track | full | duckdb | y | all | - |
| gru | - | - | - | - | - |
| knownprojects | scaffold | postgres | - | load | - |
| lift | full | duckdb | y | all | y |
| melissa | - | duckdb | - | - | - |
| pluto | partial | postgres | - | load | - |
| template | full | postgres | y | load, export, upload | - |
| zap-opendata | scaffold | - | - | - | - |
| zoningtaxlots | full | postgres | - | load | - |
<!-- build-standards:end -->

# CSCL Build Architecture

How the CSCL build turns one ETL Working GDB into the LION flat files, the SAF and other
Geosupport files, and the LION and district geodatabases, and how QA checks the result
against the legacy pipeline. Written for a developer new to CSCL; the
[README](../README.md) is the runbook and [design_doc.md](../design_doc.md) has the output
specs.

Everything runs as `dcpy lifecycle builds` stages: plan, load, build (dbt, then the
export of the recipe's `exports.tables` to parquet), package (the recipe's `package`
section), QA, upload. The transforms are a dbt project on DuckDB
(`cscl.duckdb`, from `duckdb_filename` in [`recipe.yml`](../recipe.yml)).

## The whole process

Shapes outlined in red with a dashed border come from the legacy pipeline's production
outputs (GR's releases). Everything else is built here.

```mermaid
flowchart TD
    subgraph legend["Legend"]
        direction LR
        leg_ours["built by this pipeline"]
        leg_legacy["from legacy production outputs"]:::legacy
    end

    gdb["ETL Working GDB, exported from CSCL by GR"]
    ingest["Ingest: dcp_cscl_gdb template, archived to edm-recipes"]
    prev["Previous release: citywide LION and LDF header (dcp_cscl_temp_mock_previous_release)"]:::legacy
    load["Load: one table per GDB layer; curved layers as a linear table plus table_arcs"]
    duckdb[("cscl.duckdb")]
    seeds["Seeds: text_formatting, config, lion_outputs, ..."]
    stg["staging: stg__*"]
    int["intermediate: AP topology, district boundaries, segments, nodes, LION, SAF, LDF, ..."]
    prod["product: lion_dat, saf_*, thinlion, gdb_lion, gdb_ny*, ..."]
    export["Export: exports.tables, one parquet per table in parquet/; arcs per curved layer"]
    md["product-metadata/products/cscl"]
    package["Package section: flat_files.zip; FGDBs re-curved on one xy grid, with Esri metadata; shapefiles; docs"]
    upload["Upload: the build, package and QA folders"]

    etl["edm-private/cscl_etl/{version}/: flat files and Districts FGDB"]:::legacy
    web["nyclion_{version}.zip on the DCP website"]:::legacy
    snapshot["Prod snapshot workflow: production_outputs.zip"]:::legacy
    po[("production_outputs schema")]:::legacy
    known["seeds/known_differences.csv"]:::legacy
    qa["QA stage: diffs, file and FGDB comparisons, district review, freshness, metadata drift"]
    vo["validation_output/"]

    gdb --> ingest --> load --> duckdb
    prev --> load
    duckdb --> stg --> int --> prod
    seeds --> int
    prod --> export --> package --> upload
    md --> package
    etl --> snapshot
    web --> snapshot
    snapshot --> po
    po --> qa
    etl --> qa
    known --> qa
    package --> qa
    prod --> qa
    qa --> vo --> upload

    classDef legacy fill:#fde2e1,stroke:#c0392b,stroke-width:2px,stroke-dasharray:5 5,color:#000
```

The legacy pipeline enters the build in two places:

- **QA** compares every output against the legacy release of the same version, through the
  prod snapshot (the `production_outputs` schema) and the raw prod files.
- **The LDF build** reads the previous release's citywide LION and LDF header from GR's
  outputs (`previous_citywide_lion`, `previous_ldf_header`), since the LDF documents the
  change between two releases. These are pinned CSVs; see the README's
  [LDF section](../README.md#release-inputs).

Nothing else on the build path reads a legacy output.

## Curved geometry: load to package

CSCL stores true circular arcs. DuckDB has no curve types, and its `ST_Read` linearizes
curves silently, so curved layers take a separate path: split into linear geometry plus a
table of arcs at load, plain linear SQL in dbt, re-curved at packaging.

```mermaid
flowchart LR
    src["GDB layer with arcs"]
    split["layer_to_parquet: linear GeoParquet plus arcs parquet"]
    tables[("table and table_arcs in DuckDB")]
    sql["dbt: make-valid, topology, polygonize, clip, all linear"]
    arcs["Arc sources: int__topology__arcs or the source table_arcs"]
    out["parquet/: layer.parquet and layer.arcs.parquet"]
    match["recurve_matched_parquet: vertex runs on an arc's circle become arcs again"]
    fgdb["write_gdb_from_parquet: OpenFileGDB, grid options, DOCUMENTATION"]

    src --> split --> tables --> sql --> out
    tables --> arcs --> out
    out --> match --> fgdb
```

- **Load** ([`data_loader.py`](../../../python/lifecycle/dcpy/lifecycle/data_loader.py)):
  a recipe input with `load_engine: curves` goes through
  `dcpy.geospatial.curves.layer.layer_to_parquet`, which writes the layer's linear
  geometry as GeoParquet and every arc's control points (`x0, y0, x1, y1, x2, y2`, with
  the part, ring and vertex range each one replaces) to `<table>_arcs`. Other layers load
  with `ST_Read`, and a curved layer that `ST_Read` rejects falls back to the curve path. The linearizer
  (`dcpy.geospatial.curves.linearize`) is ours, so linearization is the same everywhere
  it runs, including on prod's FGDBs in the snapshot.
- **Zero-length arcs**: GDAL's OpenFileGDB driver decodes some zero-length FGDB arcs as
  full circles. `dcpy.geospatial.curves.wkb` detects and drops them at load (see
  `_is_misread_point_arc`); otherwise a segment would come out as a giant circle.
- **Holes read as parts**: GDAL's OpenFileGDB driver can return a hole of a curved
  polygon as a separate part that overlaps its shell. The ring is stored
  counterclockwise, which Esri reads as a hole, but GDAL assigns rings to parts by
  containment and gets some of them wrong. A misread hole shows up as a counterclockwise
  exterior inside another part of the same feature, and makes the feature invalid to
  GEOS. On the 26D ETL Working GDB, 24 holes across 8 layers read this way (14 in
  HurricaneEvacuationZone) and none in AtomicPolygon. Writing a misread polygon to an
  FGDB makes that ring clockwise, which fills the hole. That happens to the source
  polygons behind CSCL-DISTRICTS-04, which the build publishes as read, and it's why
  `dcpy.geospatial.gdb.fgdb.write_metadata` refuses layers with curves.
- **dbt** sees only linear geometry. The topology keeps the arcs it traced:
  `int__topology__arcs` holds one row of control points per arc edge.
- **Export** writes each FGDB layer's table as `parquet/<table>.parquet` and, for tables
  whose `exports.tables` entry names `arcs`, the arcs it's re-curved from as
  `<table>.arcs.parquet`.
- **Package** ([`builds/packaging.py`](../../../python/lifecycle/dcpy/lifecycle/builds/packaging.py),
  `_write_fgdb`) re-curves with `dcpy.geospatial.curves.match.recurve_matched_parquet`. SQL
  moves vertices away from arc indices (make-valid, polygonize, clip), so it matches by
  geometry rather than by index: a run of consecutive vertices that lies on one arc's
  circle, inside its sweep and within the linearization tolerance, becomes that arc again
  (or the piece of it a node split off). The curved WKB then goes into the FGDB as-is.

Which arcs each layer is re-curved from (`arcs` on its `exports.tables` entry in `recipe.yml`):

| Layers | Arcs |
|---|---|
| `lion` | the centerline, shoreline, rail, subway and non-street-feature source arcs |
| 37 topology-built district layers | `int__topology__arcs` |
| `nypp` | `int__topology__arcs` and `dcp_cscl_nypdprecinct_arcs` |
| `nyap`, `nybid` | their source arcs (pass-through layers) |
| `nyhd`, `nyura`, `nyzip` | none: no curves in prod |
| `node` | none: points |

## Stages

### Plan and load

- **What**: `builds plan` resolves the recipe into `recipe.lock.yml` (input versions; the
  prod snapshot takes the build's own version through `version_env_var: VERSION`).
  `builds load` downloads each input and loads it into `cscl.duckdb`.
- **Inputs**: 57 layers of `dcp_cscl_gdb` (the ETL Working GDB, archived by
  [`ingest_templates/dcp_cscl_gdb.yml`](../../../ingest_templates/dcp_cscl_gdb.yml)),
  the two previous-release CSVs, and `dcp_cscl_production_outputs` (file type
  `parquet_bundle`: each parquet in the zip becomes a table in schema
  `production_outputs`).
- **CI guard**: the "Check prod snapshot" step in `cscl_build.yml` fails right after
  planning if the snapshot for the build's version doesn't exist, and says how to make it.

### Build (dbt)

`builds build` runs the recipe's `stage_config` `builds.build` commands: `dbt deps`,
`dbt seed`, `dbt run` and `dbt test` with the `duckdb_build` selector
([`selectors.yml`](../selectors.yml)), which is everything except the QA models
(`models/qa_int`, `models/etl_dev_qa`).

| Layer | Path | Key models |
|---|---|---|
| staging | `models/staging/` | `stg__atomicpolygons`, `segments/stg__centerline`, `stg__nodes`, one per district source |
| intermediate | `models/intermediate/` | `atomicpolygon_topology/int__topology__*`, `district_boundaries/int__boundary__*`, `segments/int__primary_segments`, `int__lion`, `saf/`, `ldf/`, `snd_and_normalizing_tables/` |
| product | `models/product/` | `lion/lion_dat`, `lion/gdb/gdb_lion`, `districts/gdb_ny*`, `saf/`, `thinlion/`, `ldf/`, ... |
| logs | `models/log_files/` | `log` (the `log.csv` export), `log_face_code_missing` (its attachment), `log_records` (both, record by record) |

SQL functions the models call beyond DuckDB's spatial extension are macros in
[`macros/duckdb_functions.sql`](../macros/duckdb_functions.sql), created at run start.
Memory is capped in [`profiles.yml`](../profiles.yml) (`DUCKDB_MEMORY_LIMIT`,
`DUCKDB_THREADS`), since GEOS allocates outside DuckDB's limit.

**The log.** Every message the build logs has an id in
[`seeds/log_messages.csv`](../seeds/log_messages.csv) (`CSCL-LOG-SAF-25`, ...), which lists
every message prod's ETL logs plus the checks only we log. Each `log__*` model emits rows
under its ids; `log` unions them into `log.csv`, prefixing each message with its id. A check
that fires thousands of times on clean data puts a count per borough in `log.csv` and its
records in an attachment (`log_face_code_missing.csv`). `log_records` puts the records back
together for QA.

**District boundaries come from the AtomicPolygon topology.** `int__topology__*` nodes
every AtomicPolygon ring into shared edges; each district type then classifies edges as
interior or exterior to its districts and polygonizes the exterior ones
([`macros/district_boundary.sql`](../macros/district_boundary.sql)). Why: adjacent
districts share exactly the same edges, with no slivers or gaps from overlaying source
polygons, and shoreline comes for free because a land-water edge is always exterior.

### Export

The build stage ends with `builds export export`, which writes the recipe's
`exports.tables` to the build output's `parquet/`: one file per table (GeoParquet when
spatial), named by its `as`. A flat file's table is its unformatted model (`lion_dat_fields`,
`saf_i_fields`, ...) or, where formatting happens in the model, its one-column text model
(`ldf_base`, `exception`, `thined_dat`); `where` picks a file's rows (one borough's) and
`order_by` their order, prod's record order. Each FGDB layer's table is its `gdb_<layer>`
model, filtered to one geometry family (`geometry_type`), with the arcs to re-curve it from
(`arcs`). Why parquet first: the database's job ends at export. Formatting and FGDB writing
run outside DuckDB, from files that can be re-packaged or inspected without the database,
and QA compares the same parquet with prod.

### Package

The package stage (`builds export package`, `dcpy.lifecycle.builds.packaging`) writes the
recipe's `package` section, one folder per dataset: `package/<dataset>/dataset_files/`
(and `attachments/`).

| Dataset | Files |
|---|---|
| `flat_files` | `flat_files.zip`: every Geosupport flat file and log (entries naming `archive: flat_files.zip`); `cscl_exports.md` in attachments |
| `lion` | `nyclion_<version>.zip`: the LION gdb (lion, node, node_stname, altnames) |
| `districts` | `v<VERSION>_Districts.gdb.zip`: the 43 district layers |
| each district dataset in product metadata (`state_assembly_districts`, ...) | its shapefiles, e.g. `nyad.zip` and `nyadwi.zip` |

- **Fixed-width files**: `dcpy.utils.fixed_width.parquet_to_dat` formats a table's rows with
  the entry's `layout` (`seeds/text_formatting/`), CRLF. Without a layout (LDF, Exception,
  thined), the table's one text column is written line by line. `nyc.thinlion` ends with a
  DOS end-of-file byte (`eof_marker`).
- **CSVs**: written by DuckDB, as the database export did; `header: false` and
  `line_endings: crlf` where prod's are.
- **FGDBs** (for 26d, `nyclion_26d.zip` and `v26D_Districts.gdb.zip`): each layer is
  re-curved (above), then written with `dcpy.geospatial.gdb.write.write_gdb_from_parquet`.
  Every layer gets the source GDB's xy grid (`package.defaults.layer_options`), so source
  vertices round-trip exactly and computed ones snap to the 1e-4 ft grid.
- **Esri metadata**: each FGDB layer names its product-metadata dataset
  (`metadata_dataset`; the lion layer is the `lion` dataset's own) and the entry its file
  (`file_id`: `lion_gdb`, `districts_gdb`). Its layer metadata is built from
  [`product-metadata/products/cscl/`](../../../product-metadata/products/cscl/)
  (`dcpy.geospatial.esri_metadata.build_layer_metadata`) and passed as the OpenFileGDB
  `DOCUMENTATION` option.
- **Shapefiles**: 38 district layers also ship as shapefiles, written from the same linear
  parquet into their dataset's folder, ASCII with no `.cpg`, the parts in a
  `<layer>_<version>/` folder in the zip. Each is stamped (`.shp.xml`) from the dataset's
  product-metadata file of the same filename.
- **Dataset metadata**: a package dataset product metadata lists also gets its OTI data
  dictionary and `packaged_metadata.yml`.
- **Docs**: the `builds.package` command `scripts/generate_docs.py` writes
  `flat_files/attachments/cscl_exports.md`.

### QA

`builds qa run` first checks that every FGDB layer the package section stamps has
metadata attributes equal to the packaged layer's fields (`dcpy.lifecycle.builds.qa.gdb_metadata_drift`), then runs the
recipe's `builds.qa` commands. Results go to `<QA_DIR>/validation_output/`, which is
uploaded with the build and read by the QA app's CSCL pages (`apps/qa/src/pages/cscl*`).

```mermaid
flowchart TD
    subgraph legend["Legend"]
        direction LR
        leg_ours["built by this pipeline"]
        leg_legacy["from legacy production outputs"]:::legacy
    end

    etl["edm-private/cscl_etl/{version}/"]:::legacy
    web["nyclion_{version}.zip, DCP website"]:::legacy
    snap["build_prod_snapshot.py via cscl_prod_snapshot.yml"]:::legacy
    bundle["edm-private datasets/dcp_cscl_production_outputs/{version}/production_outputs.zip"]:::legacy
    po[("production_outputs schema")]:::legacy
    files["prod files pulled to QA_DIR/prod"]:::legacy
    known["seeds/known_differences.csv"]:::legacy

    build[("build tables in cscl.duckdb")]
    parquet["the build's parquet (exports.tables)"]
    pkg["packaged flat_files.zip and FGDBs"]
    md["product-metadata"]

    drift["gdb_metadata_drift: fails the QA stage on drift"]
    fresh["source_freshness.py"]
    models["qa_models: qa_int, qa__diffs_*, qa__boundary__*_vs_prod, qa__district_review_*"]
    flat["validate_outputs.sh and summarize_diffs.py"]
    cmp["compare_gdb.py"]
    review["district_review_gdb.py"]
    report["build_diffs_report.py and zip_diff_rows.py"]
    vo["validation_output/"]
    app["QA app"]

    etl --> snap
    web --> snap
    snap --> bundle --> po
    etl --> files
    po --> models
    po --> fresh
    build --> models
    build --> fresh
    known --> models
    files --> flat
    files --> cmp
    pkg --> flat
    parquet --> cmp
    pkg --> drift
    md --> drift
    models --> review
    models --> report
    flat --> report
    cmp --> report
    fresh --> vo
    review --> vo
    report --> vo
    vo --> app

    classDef legacy fill:#fde2e1,stroke:#c0392b,stroke-width:2px,stroke-dasharray:5 5,color:#000
```

| Step (`recipe.yml` `builds.qa`) | What it checks | Output |
|---|---|---|
| (built in) `gdb_metadata_drift` | product-metadata attrs vs packaged layer fields; fails on drift | the QA stage's exit code |
| `source_freshness` | our source layers' dates vs signs of prod's extract date; a report, never a failure | `source_freshness.csv` |
| `qa_models` | field-level diffs vs `production_outputs` (`models/etl_dev_qa/diffs/qa__diffs_*`), district geometry vs prod for every layer, district review tables, log message counts | tables in `cscl.duckdb` |
| `pull_prod_files`, `unpack_flat_files`, `compare_flat_files`, `summarize_diffs` | line-level diff of every packaged flat file (from `flat_files.zip`) vs prod's (`poc_validation/validate_outputs.sh`) | one file per output, `validation_summary.csv`, `diffs_summary.csv` |
| `compare_gdbs` | each FGDB layer's parquet vs prod's FGDB layer, both linearized by `dcpy.geospatial.curves`: columns, row counts, areas, keyed rows (`poc_validation/compare_gdb.py`) | `<gdb>_comparison.csv` |
| `district_review_gdb` | each district layer next to prod's, with symmetric-difference pieces and metrics | `district_review.gdb.zip` |
| `diffs_report`, `zip_diff_rows` | one row per output file across all of the above; diff rows zipped for the QA app | `diffs_report.csv`, `diff_rows.zip` |

**Why a parquet snapshot of prod.** `poc_validation/build_prod_snapshot.py` parses each
release's legacy outputs once, into `production_outputs.zip`, and the build loads it like
any other input. Prod's FGDB layers go through the same linearizer as our sources, so a
geometry diff is a real difference rather than two linearizers disagreeing, and QA needs
no database outside the build. The raw prod files are still pulled for the line-level
comparisons and for `compare_gdb.py`, which reads prod's FGDBs through the same
linearizer and compares them with our parquet (not our packaged FGDBs: the same rows,
before packaging re-curves them).

**Known differences are a seed.** [`seeds/known_differences.csv`](../seeds/known_differences.csv)
is the reviewed list of accepted and open differences from prod, each with a stable ID
(`CSCL-LION-04`, ...). The `qa__diffs_*` models cite those IDs to mark a diff as accounted
for; `tests/assert_known_difference_citations.sql` fails if a cited ID is missing. A
difference that's gone from the `qa__diffs_*` models loses its row, and its ID is retired.
The export doc's known-differences sections are generated from it. Why a seed: the record lives next to the code that cites it,
reviewed in PRs, and dbt can test it.

### Upload

The build uploads each stage's folder: the package (`package/<dataset>/`), and QA's
`validation_output/` (read by the QA app).

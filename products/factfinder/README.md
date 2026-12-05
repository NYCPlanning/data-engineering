# db-factfinder


## Overview: Outputs
Factfinder outputs four datasets
1. 2010 Census
2. 2020 Census
3. ACS Current:  a current five-year window of the ACS (e.g. 2019-2023), 
4. ACS Previous: a benchmark/comparison window from the past (e.g. 2006-2010)

Those datasets also include product metadata, effectively a data dictionary. 

## Build Instructions

### 1. Ingest
We need to ingest a few data sources for this dataset, for both ACS and Census. This is a somewhat unique 
product in that Population will hand us corrections to datasets from previous years, and those changes 
are integrated into recipes. There are two types of dataset that might require new ingested versions:

The Population files for the current window (`dcp_pop_acs`, `dcp_pop_decennial_dhc`, `dcp_pop_decennial_ddhca`) have no ingest template.
Their sheet layouts change between deliveries, and we plan to stop relying on hand-made Excel files from Population.
Until then, archive a delivery by uploading the workbook as-is to `s3://edm-recipes/datasets/<dataset>/<version>/<dataset>.xlsx`, then pin that version in `acs.yml` or `decennial.yml`.
That's all library did for these files. Its old templates, with notes on each file, are in `ingest_templates/library_deprecated/`.

#### Census
Unless you're reading this in the year 2031, you probably don't need to create an entirely new census dataset to ingest. 
You'll need to ingest updated 2020 Census data though.

Also, there may be fixes/corrections/updates to census data from 2020. 
For example, in the most recent update, we were given a file called `Select2010DataForRefresh_for1923Update.xlsx`
containing corrections to the census 2010 dataset. In such cases, you should take pull the existing 2010 data in recipes, amend(*) it, and ingest this new version.

Note: the corrections could be either for 2010 dhc or the ddhc. Make sure you apply them in the right file!

(*) There's not a set-in-stone way to amend these datasets. (AR note: in 2025, I used the DCPY excel utils to do a cross-file vlookup)

#### ACS
Similar to the Census, there may be corrections to the previous window of the ACS data. In this case, it's slightly more complicated in that 
1) new variables may be introduced in the current window (e.g. 2019-2023) that are not present in the previous, and
2) we have four recipes for previous-window (e.g. 2006-10) ACS data, one recipe for each of the census categories of demography, housing, social and economic.

In the 2024 update, for example, we were given a file with new variables for housing for 2006-10. In such a case, we need to 
1) determine which previous-window file the new variables belong in
2) add them there
3) ingest the updated data.

## Running the Build
Code in this repo primarily:
1. Pulls data from the Census Bureau and doing statistical calculations.
   This is not applicable if DCP Population hands us files, as they have done in the 2019-2023 update.
  
2. Runs pipelines to build Decennial and ACS datasets. 
   You'll probably want to run both `products/factfinder/run.py` for both 'acs' and 'decennial'

### Command

Run from the **repo root**, with the environment loaded (direnv, or an activated `.venv`, so
`API_KEY` and the recipe credentials are set):

```bash
python3 -m products.factfinder.run <dataset> <version>
# e.g. the 2019-2023 ACS update (recipe version 2024):
python3 -m products.factfinder.run acs 2024
```

`<dataset>` is `acs` or `decennial`; `<version>` is the recipe version (e.g. `2024`) — which is
the data's *vintage*, not the PFF release version used in publishing paths below.

### Output

Build artifacts land under `.lifecycle/` (gitignored):

- `.lifecycle/builds/load/<recipe_id>/<version>/` — source data pulled from `edm-recipes`
  (e.g. `dcp_pop_acs/2024/dcp_pop_acs.xlsx`)
- `.lifecycle/builds/build/factfinder/<dataset>/<vintage>/` — the build output: `<dataset>.csv`
  plus `metadata.json`

So the 2024 ACS run writes `.lifecycle/builds/build/factfinder/acs/2024/acs.csv` — the local
build output to QA before it's promoted/published.

### Publishing

PFF is **not** wired into the shared publishing tooling — no `promote_to_draft.yml`, no `dcpy`
publish command — because its folder layout can't be produced by `DraftKey`/`PublishKey`
(`dcpy/lifecycle/stores/models.py`), which give `<product>/draft/<version>/<revision>` and
`<product>/publish/<version>`. PFF's is:

```
edm-publishing/db-factfinder/<stage>/<datasource>/<vintage>/<version>/
```

| segment | values | notes |
| --- | --- | --- |
| `<stage>` | `draft`, `publish` | `main` is legacy but still live — see below |
| `<datasource>` | `acs`, `decennial` | |
| `<vintage>` | acs: `2024`, `2010`; decennial: `2020`, `2010` | the years the data describes (ACS `2024` = the 2019–2023 window) |
| `<version>` | draft: `2026_3`; publish: `2026` | PFF release year, with a `_<n>` draft revision suffix |

The two extra segments exist because the app builds its URL as
`$BASE_URL/$datasource/$year/$version/$datasource.csv`
([`migrations/etl.sh`](https://github.com/NYCPlanning/labs-factfinder-api/blob/master/migrations/etl.sh)) —
one segment each, which is why our version and draft revision are fused into a single `2026_3`
folder name rather than nested.

Each folder holds `<datasource>.csv` and `metadata.json`, copied up from the local build output at
`.lifecycle/builds/build/factfinder/<datasource>/<vintage>/`. ACS drafts should also carry
`metadata_diffs.txt`, the variables added and dropped versus the previous ACS year — generate it
with `qa/compare_acs_metadata.py <current_year> <previous_year>` (e.g. `2024 2023`).

Examples from the 2026 release:

- `db-factfinder/draft/acs/2024/2026_3/`
- `db-factfinder/draft/acs/2010/2026_3/`
- `db-factfinder/draft/decennial/2020/2026_1/`
- `db-factfinder/publish/acs/2024/2026/`
- `db-factfinder/publish/decennial/2020/2026/`

Use `products/factfinder/publish.py` for both copies rather than assembling the path by hand —
it's the only place the segment order is defined, and it rejects a swapped vintage/version:

```bash
# upload the local build output as a new draft
python3 -m products.factfinder.publish draft acs 2024 2026_3
# promote the draft that passed QA, dropping the revision suffix
python3 -m products.factfinder.publish publish acs 2024 2026_3
```

Keep the draft folders after publishing — the app reads from `draft/` until AE repoints it at
`publish/`. Drafts that were built but never released get a `_unused` suffix (e.g.
`2026_4_unused`), which also stops `publish.py` from accepting them as a version.

### Handoff to Application Engineering

The app pins each dataset's path in code, so a data update isn't finished until AE changes it.
Hand them the datasource / vintage / version for all four datasets and point at:

- `special-calculations/data/constants.js` — `ACS_LATEST_TABLE_NAME`, `ACS_LATEST_VERSION`,
  `ACS_EARLIEST_TABLE_NAME`, `ACS_EARLIEST_VERSION`, and the `DECENNIAL_*` equivalents.
  `*_TABLE_NAME` is the vintage, `*_VERSION` is the version folder.
- `migrations/etl.sh` and `migrations/metadata.sh` — `BASE_URL` selects the stage. Both moved from
  `ar_build` to `draft` in [PR #362](https://github.com/NYCPlanning/labs-factfinder-api/pull/362);
  switching to `publish` is another edit to those same two lines.

### Other prefixes under `db-factfinder/`

- `main/` — **do not delete.** `migrations/cli.sh` still loads
  `main/support_geoids/$version/support_geoids.csv`, pinned by `GEOGRAPHY_VERSION` in
  `constants.js`. Its `acs/` and `decennial/` trees are the pre-2025 layout
  (`<datasource>/<vintage>/<date>` plus a `latest/`) and are no longer written to.
- `ar_build/` — ad-hoc build location, superseded by `draft/` and unread since PR #362.
- `publish/2022v1/`, `2023v1/`, `2024v1/` — publish versions predating the datasource-first
  layout, so they sit alongside `publish/acs/` and `publish/decennial/`.
- `draft/DEPRECATED/` — the old `draft/<version>/<revision>/` layout, parked.


## Cheatsheet On The Data Sources 

### ACS (American Community Survey)
- conducted every month, sent to ~3.5 million people
- goes deeper than the decennial (e.g. education qs)
- DCP Population maintains two rolling 5-year-average datasets, one for new data (e.g. 2019-2023)
  and another for reference from the last century, 2006-2010. These are used as the comparison 

### Census (AKA the decennial)
- conducted every decade
- targets every household in the US
- Drives the mapping of all the Geo types from the census below. 

We maintain two recipes:
- `dcp_pop_decennial_ddhca`: the extra "d" means "detailed", specifically referring to ethnic breakdowns. This data is not available at the CB level.
- `dcp_pop_decennial_dhc`: the rest of the census data

Note that both files contain data aggregated at non-Census geotypes, CCD and CD. Specifically, 
- ddhca has `CCD`s
- dhc has both `CCD`s and `CD`s

TODO: figure out why they're different


## TLDR / Cheatsheet for Geotypes in the PFF app

The brackets, e.g. [census], indicate which datasets apply to which geotypes in the PFF app.
e.g. for Census Block, only census data is available, but not ACS data.

### Geo types From the Census Bureau:

#### CB (Census Block)
An actual city block.
[census] 
(*note that for CB we don't have "detailed" census data. "detailed" refers to ethnic breakdown)

#### CT
collection of CBs, ranging from 1.2k to 8k people. When they get too large/small, they're divided or merged
[census, ACS]

#### NTA
Approximation of a neighborhood (e.g. Park Slope) built out of Census Tracts. 
[census, ACS]


So All together, the building blocks are:
#### CDTA > NTA > CT > CB
(where ">" means "is composed of")

### Geo types From NYC:
#### CCD (city council districts)
Redrawn each decade for census. 
[census, ACS]

#### CDTA: 
approximation of a CD, composed of NTAs.
[census, ACS]

#### CD (community district)
Similar in size/location to CCD, but are effectively unchanging (at least since 1975)
[census (non-detailed, similar to CB)] 

### Geo types From Both:
City and Borough


# Known Projects Database (KPDB)

KPDB shows where new housing is expected in New York City, project by project.
It pulls projects from nine sources, figures out which records describe the same
project so units don't get counted twice, applies assumptions about when the
units will get built, and adds everything up by geography.

It's used for growth planning citywide and by neighborhood, and it's what the
School Construction Authority's Housing Pipeline is built from.

> **Disclaimer**
> This is not a housing projection produced by DCP, and DCP can't say that each
> of these developments will actually lead to housing being built. KPDB doesn't
> cover future as-of-right growth, or growth from projects that haven't shown up
> in the sources below yet.

KPDB is experimental, gets built about once a year, and isn't published
publicly. Builds go to `edm-publishing` under `db-kpdb/build/<build name>`.

## Data sources

Recipe inputs are versioned in `edm-recipes` and listed in `recipe.yml`. Agency
files are put together by hand, read from `edm-private`, and named with their
date in `python/__init__.py`.

| Source | From | How it arrives |
|---|---|---|
| DOB permits and jobs | [Housing Database](../developments) (`dcp_housing`) | recipe, latest |
| DCP Applications | ZAP (`dcp_projects` and friends) | recipe, latest |
| HPD RFPs | HPD | agency file |
| EDC projected projects | EDC | agency file |
| Empire State Development | ESD | agency file |
| Neighborhood study rezoning commitments | DCP | agency file |
| Neighborhood study projected sites | DCP | agency file |
| Future neighborhood studies | DCP | agency file |
| DCP planner-added projects | DCP planners | agency file |

The last two are **speculative and not site-specific**. Future neighborhood
studies aren't deduplicated and get a certainty discount, since those rezonings
haven't been adopted. Depending on what you're doing, it can make sense to leave
both out.

Two things to watch out for with dates:

- DOB and DCP Application both get updated constantly and are pinned
  separately, so they can end up covering different periods. Use the latest of
  each. `assert_project_and_dob_data_align` warns if they drift apart.
- Version labels are release tags, not cutoffs. `dcp_housing` `25Q4` has records
  going into January 2026.

## Concepts

**Record.** One row from one source, with a `record_id`. The same building often
shows up as several records: a DOB job, a DCP application, and a planner's note
can all describe it.

**Cluster.** A first pass at grouping non-DOB records that sit next to each
other, using `ST_CLUSTERDBSCAN(geom, 0, 1)`. The distance is zero, so records
only cluster if their geometries actually touch. Clustering chains: if A touches
B and B touches C, all three end up in one cluster even though A and C don't
touch. That's usually why a cluster looks bigger than it should.

A second pass then breaks clusters back up. It takes every place where two
records in the cluster overlap, unions those into one shared area, and keeps
only the records that overlap it, contain it, or sit inside it. A record that
only got into the cluster by touching a neighbor, without touching the shared
area, gets dropped. So a cluster is a starting point, not the answer.

DOB records don't get clustered. They're matched to non-DOB records separately,
by location and with a date check so a DOB job only matches a project from
around the same time. Neighborhood Study Rezoning Commitments and Future
Neighborhood Studies are left out of clustering too, because their units aren't
deduplicated against other sources.

**Project.** The grouping that sticks: a set of records treated as one
development, stored as an array in `project_record_ids` with a `project_id`. A
record that didn't match anything becomes a project by itself. Corrections work
at this level, either moving a record from one project to another or merging two
projects. [Project types](project_types.md) lists the kinds of projects the build
makes, with examples.

**Deduplication.** Within a project, units only get counted once. Sources are
ranked, and each record's units are reduced by whatever the higher-ranked
records in that project already claimed, with zero as the floor:

1. DOB
2. HPD RFPs
3. EDC Projected Projects
4. DCP Application
5. Empire State Development Projected Projects
6. Neighborhood Study Rezoning Commitments
7. Neighborhood Study Projected Development Sites
8. DCP Planner-Added Projects

**Gross and net units.** `units_gross` is what the source said. `units_net` is
what KPDB counts after deduplication, so adding up `units_net` across a project
gives you its units without double counting.

## How the build works

1. **Dataloading.** Recipe inputs through `dcpy`, agency files through
   `01_dataloading.sh`.
2. **Build** (`02_build.sh`). Map each source into a common schema, combine
   them, match records that describe the same project, deduplicate units, and
   make `kpdb`.
3. **Aggregate** (`03_aggregate.sh`). Assign projects to geographies and add
   them up, using dbt.
4. **Export and upload.** The `exports` section of `recipe.yml` lists every
   output file. `dcpy lifecycle builds export export` writes them, and the
   workflow pushes them to `edm-publishing`.

Corrections get applied at a few points from reviewed CSVs. How to write,
review, and ingest them is in the
[wiki](https://github.com/NYCPlanning/data-engineering/wiki/Product:-KPDB).
`corrections_reference` has one row per correction, from every
corrections file, with whether it took effect in kpdb and why not.

### Assigning projects to geographies

Each project is matched to the boundaries it falls in, then its units are split
between them.

- Which geometry gets used depends on the project. Large developments, multi-lot
  subdivisions, and neighborhood studies are matched as polygons. Everything
  else is matched on its centroid. This gets decided once, in `kpdb_match_geom`.
- A project matched as a polygon only gets assigned to a boundary it covers at
  least 10% of.
- Units are split by how much of the project's area is in each boundary. Those
  shares are then scaled to add up to 1, so a project that lost a small piece to
  the 10% rule still has all its units assigned.
- A project that doesn't match any boundary gets assigned to one it intersects.

### Phasing

Units get put in three buckets, as a share of each project's net units: within 5
years, 5 to 10 years, and after 10 years. Some sources give us the shares. For
the rest we assume them from project status.

A fourth share, uncertain timing, holds units with no expected timing yet. They
count in `future_units_without_phasing`, but not in any year bucket or in
`future_phased_units_total`. Only future neighborhood studies use it so far.

Source | Project type | Shares | Bucket
-- | -- | -- | --
DOB | Complete | assumed | counted as complete
DOB | Permit issued, application filed, in progress | assumed | within 5 years
DOB | Inactive (not withdrawn) | none | without phasing
DOB | Withdrawn | assumed | left out
DCP Application | all statuses except Record Closed | assumed | 5-10 years
DCP Application | Record Closed | assumed | left out
HPD RFPs | | given | within 5 years
EDC | | given | EDC's build year
Empire State Development | | planner input | one project, Atlantic Yards
Neighborhood study commitments | Downtown Far Rockaway, Inwood | given | EDC estimates
Neighborhood study commitments | Jerome, Bay Street | given | planner estimates
Neighborhood study commitments | ENY, East Harlem | assumed | within 5 years of the rezoning effective date
Neighborhood study projected sites | | assumed | spread evenly over the buildout
Future neighborhood studies | with an adoption date | given | spread over the buildout
Future neighborhood studies | without an adoption date | given | uncertain timing

**These buckets are relative, not calendar dates.** DOB phasing follows job
status, so it moves every build. Shares that come from a source were written on
whatever date that file was made. So "within 5 years" counts from roughly
whenever the build ran, not from a fixed year.

EDC is the one source that reads a year. Its buckets count from the latest
complete year in `dcp_housing` (the newest year with a Q4 completion), not from
the build date. With 26Q4 data that year is 2026, so within 5 years means a build
year of 2031 or earlier. These are the same years the CPP outputs use.

## Outputs

Files are in five folders under `dataset_files/`, with `source_data_versions.csv` in
`attachments/`. Only the shapefiles and the file geodatabase are zipped.

| Folder | Files | What's in it |
|---|---|---|
| `kpdb/` | `kpdb` (`.csv`, `.shp.zip`, `.gdb.zip`) | one row per project record, the main product |
| `review/` | `review_*`, `combined` | tables for reviewing project records and groupings |
| `corrections/` | `corrections_main.csv`, `corrections_project.csv`, `corrections_dob.csv`, `zap_record_ids.csv`, `corrections_reference.csv`, `zap_record_ids_reference.csv` | the Housing team's corrections files exactly as the build read them, to edit and send back, and two reports: what each correction did, and what the build did with each ZAP project, with candidates to add to `zap_record_ids` |
| `aggregation/` | `longform_*_output.csv`, `future_units_by_*.csv`, `summary_record_phasing.csv` | project-level and summary tables by census tract, NTA, CDTA, community district, school district, elementary school zone, and school subdistrict, and a phasing summary |
| `cpp/` | `cpp_housing_growth_*.csv` | housing growth by NTA, community district, and borough, plus the map legend, for the Capital Projects Portal |

The four input files in `corrections/` are copied by the build workflow, not written by the recipe's exports. The build reads only those four by name, so the two reports can be sent back with them.

### Capital Projects Portal outputs

[![CPP housing growth timeline](../../docs/diagrams/cpp_housing_growth_timeline.drawio.png)](../../docs/diagrams/cpp_housing_growth_timeline.drawio.png)

The timeline above shows what span each source and each column covers, which figures are
totals and which are net change, and where the source runs past the last window.

Two CSVs, one row per geography, with the years written into the column names.
Shown here at the current `dcp_housing` pin:

| Column | What it is |
|---|---|
| `geography_id` | NTA or community district code |
| `units_2020_census` | 2020 Census count, as of April 1 2020 |
| `units_2020` | units as of the end of 2020: the census count plus the rest of that year |
| `completed_units_2016_2025` | net units completed over the past 10 years |
| `completed_units_2021_2025` | net units completed between `units_2020` and `units_2025` |
| `units_2025` | `units_2020` plus the line above |
| `projected_completed_units_2026_2035` | KPDB units phased within the next 10 years |
| `projected_units_2035` | `units_2025` plus the line above |

Year-labeled counts are as of the end of that year, so a project completed in
2025 counts toward 2025. The Census counts housing as of April 1 2020, so
`units_2020` adds the rest of 2020 to it and `units_2020_census` keeps the raw
number.

#### Map legend

`cpp_housing_growth_layers` carries the five natural-break classes the app colors
geographies by, one set per geography and measure, plus a Net loss class where a
measure goes negative. Breaks are Fisher's exact algorithm, recomputed every
build, so a class boundary moves when the values move.

| Column | What it is |
|---|---|
| `geo` | `nta`, `cd`, or `boro` |
| `range` | `past`, `latest`, or `projected` |
| `geoName` | always null; the app's table shape carries it for a borough layer we don't produce |
| `rangeMin` / `rangeMax` | class bounds |
| `rangeLabel` | display string, or `Net loss` |
| `colorHex` / `colorRgba` | from the `cpp_housing_growth_colors` seed; rgba is derived from hex so the two can't disagree |

The app has to match this assignment rule or the classes stop being disjoint,
since they share boundaries:

- `Net loss` is `units < 0`
- the class whose `rangeMin` is 0 is `0 <= units <= rangeMax`
- every other class is `rangeMin < units <= rangeMax`

Negative values are excluded from the break computation, so the classes describe
growth only and every decline falls in the one grey class. `units_2025` does go
negative, in the park and airport NTAs that pick up demolition jobs from their
neighbors.

Boroughs aren't classified. There are only five, so each takes one step of the
ramp ordered by value, with `geoName` set and `rangeMin` = `rangeMax` = its
value. Match those rows on `geoName`, not on the bounds.

`cpp_housing_growth_boro` rolls up the CD model, so each borough equals the sum
of its CDs (`assert_cpp_boro_matches_cd`). An NTA rollup by borough code
wouldn't: Rikers Island's NTA is coded Bronx, but it's in Queens CD 1.

KPDB's own allocations agree per borough across geographies because every KPDB
geography is allocated against land-only boundaries. The water-included community district and tract
files reach across the East River and put Brooklyn waterfront projects in
Manhattan ([#2633](https://github.com/NYCPlanning/data-engineering/issues/2633)).
`assert_boundaries_agree_by_borough` fails the build if CD, tract, and NTA
allocations stop agreeing per borough.

`units_2020_census` is the only fixed number. Every other year in those column
names comes from the `cpp_latest_complete_year` var in `dbt_project.yml`, which
has to match the latest calendar year the pinned `dcp_housing` fully covers.
Bump the pin and you bump the var, and the windows and the column names move
together. `assert_cpp_window_matches_dcp_housing` fails the build if the two
drift apart, which they otherwise would do silently: the numbers stay correct
for their labels, so nothing else notices.

The projected years are a labeling convention on top of that. KPDB picks a
phasing bucket from record status, not from a date, so read that column as
"units KPDB expects within ten years of the build" and see the phasing caveat
above. Both `completed_units_*` columns are net of demolitions and lost units,
so they aren't gross completions.

## Running a build

Builds run through the `KPDB - Build` GitHub workflow. To run the phases
locally, with `BUILD_ENGINE_SCHEMA` set and recipe inputs loaded:

```bash
cd products/knownprojects
./bash/01_dataloading.sh   # agency files from edm-private
./bash/02_build.sh         # combine, match, deduplicate
./bash/03_aggregate.sh     # assign to geographies (dbt)
python3 -m dcpy lifecycle builds export export --recipe-path recipe.lock.yml  # write output files
```

## Updating source data

Recipe inputs get updated in `edm-recipes` and referenced in `recipe.yml`. Check
that `dcp_housing` and the ZAP datasets cover a similar period before building.

Agency files are requested from partners, uploaded to `edm-private` under
`dcp_housing_team/db-knownprojects/`, then referenced by filename in
`python/__init__.py`:

- Empire State Development, `esd_projects`
- EDC projections and shapefile, `edc_projects` and `edc_dcp_inputs`
- Neighborhood study commitments, `dcp_n_study`
- Past and future neighborhood studies, one file split by its `status` column, `dcp_neighborhood_studies`
- HPD RFPs, `hpd_rfp`
- DCP planner-added projects, `dcp_planneradded`

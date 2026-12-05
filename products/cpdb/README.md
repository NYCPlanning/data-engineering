# Capital Projects Database (CPDB)

The Capital Projects Database (CPDB) captures key data points on potential, planned, and ongoing capital projects sponsored or managed by a capital agency in New York City.

Each version is built from one release of OMB's Capital Commitment Plan, plus FISA budget data and Checkbook NYC spending. See the [Capital Planning Glossary](../../docs/glossary-capital-planning.md) for the terms, the budget cycle, and how CPDB versions are named.

## How the build works

[`cpdb.sh`](cpdb.sh) runs these in order:

1. `dbt build --select staging`: stage the recipe inputs.
2. [`bash/01_preprocessing.sh`](bash/01_preprocessing.sh): fix up the DOT bridges data.
3. [`bash/02_build.sh`](bash/02_build.sh): load `data/sprints.sql` and geocode the agency-verified addresses. These are the two pieces still built outside dbt.
4. `dbt build --select intermediate core product`: everything else, including mapping projects (below).
5. [`bash/04_analysis.sh`](bash/04_analysis.sh): summary tables by agency and community district, and a check for projects mapped outside NYC.
6. [`bash/05_export.sh`](bash/05_export.sh): write the outputs. Files for reviewing the build go in `review/`.

## How projects get mapped

Each source that has a location for a project is a candidate (`int__project_geom_candidates`). A project gets the geometry of its highest-priority candidate. The exact order is the `priorities` list at the top of that model. The sources are grouped by method, in this order:

| Method | Sources | How a bad location gets fixed |
|---|---|---|
| `dcp manual` | `seeds/dcp_manual_locations.csv` | Edit the seed |
| `agency verified` | `seeds/dcp_cpdb_agencyverified.csv`, agencies' answers about their projects | Ask the agency, or add a manual location |
| `agency dataset` | DDC, EDC, DPR, and DOT project data with FMS IDs | Ask the agency, or add a manual location |
| `dcp manual legacy` | `dcp_manual_geoms_2020`, `dcp_json`, and `data/sprints.sql`, older DCP files that are no longer updated | Add a manual location |
| `string match` | Matches between project descriptions and park or facility names | Change the rules, or add a manual location |

A manual location names one building (BIN), tax lot (BBL), or DPR park (`gispropnum`). Buildings and lots are mapped as their centroid, and parks as their polygon. A project can have several rows.

String matches, in priority order (`int__project_geom_candidates_string_match`):

1. **DPR park ID.** A DPR project whose description has a park ID like `Q020` gets that park.
2. **DPR park name.** A DPR project whose description contains a park's name gets that park, longest name first. Generic names like PARK and PLAZA are skipped. DPR project IDs like `P-405...` give the park's borough in their first digit (1 Bronx, 2 Brooklyn, 3 Manhattan, 4 Queens, 5 Staten Island), and parks in other boroughs are skipped. When several parks share the name, the largest wins.
3. **DPR park name, close spelling.** Like the last, for descriptions within 3 edits of a park name.
4. **Facility name.** A project from one of 14 agencies whose description contains a facility's name from the Facilities Database. Names need at least 3 words, and must be at one place: one facility, or several on the same tax lot.

The product then drops the geometry when DCP flagged it as bad (`seeds/cpdb_badgeoms.csv`) or the agency said the project can't be mapped. Some agency datasets are exempt from some of these, and manual locations are never dropped. The rules are in `int__project_geom`.

`review/cpdb_mapping_summary_by_source.csv` counts projects by the source that won.

## Important files

- [`recipe.yml`](recipe.yml): input datasets and the version being built
- [`cpdb.sh`](cpdb.sh): build entrypoint (`./cpdb.sh build`), run by the [build workflow](../../.github/workflows/cpdb_build.yml)
- [`models/`](models/): dbt models
- [`seeds/`](seeds/): dbt seeds, documented in [`seeds/_seeds.yml`](seeds/_seeds.yml)

## Links

- CPDB on Open Data
  - [Projects](https://data.cityofnewyork.us/d/fi59-268w)
  - [Mapped Projects (Points)](https://data.cityofnewyork.us/d/h2ic-zdws)
  - [Mapped Projects (Polygons)](https://data.cityofnewyork.us/d/9jkp-n57r)
  - [Commitments](https://data.cityofnewyork.us/d/djxg-kcfi)
- [Data dictionary](https://s-media.nyc.gov/agencies/dcp/assets/files/excel/data-tools/bytes/cpdb_data_dictionary.xlsx)
- [DCP datasets](https://www.nyc.gov/content/planning/pages/resources?search=capital#datasets), where the old Bytes of the Big Apple page now redirects
- [Wiki page](https://github.com/NYCPlanning/data-engineering/wiki/Product:-CPDB) with more in-depth information

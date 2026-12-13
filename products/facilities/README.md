# Facilities database (FacDB)

The City Planning Facilities Database aggregates tens of thousands of records from dozens of public data sources provided by City, State, and Federal agencies.

While each source agency classifies its facilities according to their own naming systems, we have grouped all facilities and program sites into the following seven categories to help planners navigate the data more easily:

* Health and Human Services
* Education, Child Welfare, and Youth
* Parks, Gardens, and Historical Sites
* Libraries and Cultural Programs
* Public Safety, Emergency Services, and Administration of Justice
* Core Infrastructure and Transportation
* Administration of Government

Within each of these domains, each record is further categorized into a set of facility groups, subgroups, and types that are intended to make the data easy to navigate and more useful for specific planning purposes. Facility types and names appear as they do in source datasets, wherever possible. A full listing of the facility categories is provided in the data dictionary.

## Charter mandate

FacDB helps the city meet section 204(d) of the [New York City Charter](https://codelibrary.amlegal.com/codes/newyorkcity/latest/NYCcharter/0-0-0-899), which covers the citywide statement of needs:

> The statement of needs shall be accompanied by a map together with explanatory text, indicating (1) the location and current use of all city-owned real property, (2) all final commitments relating to the disposition or future use of city-owned real property, including assignments by the department of citywide administrative services pursuant to clause b of subdivision three of section sixteen hundred two, and (3) to the extent such information is available to the city, (i) the location of health and social service facilities operated by the state of New York or the federal government or pursuant to written agreement on behalf of the state or the federal government; and (ii) the location of transportation or waste management facilities operated by public entities or by private entities pursuant to written agreements with public entities, or by other private entities that provide comparable services. Information which can be presented most effectively in text may be presented in this manner. In addition to being transmitted with the statement of needs pursuant to subdivision a of this section, such map shall be kept on file with the department of city planning and shall be available for public inspection and copying. The map shall be updated on at least an annual basis.

GDE maintains two datasets to meet these requirements: City Owned and Leased Properties (COLP) and FacDB. The [Capital Projects Portal](https://capitalprojects.nycplanningdigital.com/) is the map.

## Facility condition scores

FacDB publishes facility condition scores (FCS) from OMB's Asset Information Management System (AIMS). AIMS surveys city buildings and scores each one overall, for its architecture, and for its systems. The scores come from the `omb_aims_buildings` source, which the omb-aims repo produces. Grades are AIMS's public grades, which show an F as a D.

Each surveyed building is also a FacDB record of its own, so a building no other source lists still appears. Where an AIMS building shares a BIN with records from other sources, the records at that BIN decide which ones carry the scores:

| AIMS buildings : other records at a BIN | Result |
|---|---|
| 1 : none, or only program records | The AIMS record stays, with its scores. |
| 1 : one or more facility records | Each facility record gets the building's scores. The AIMS record is dropped. |
| Several : any | Each AIMS building keeps its own record and scores. The other records at the BIN stay unscored. |
| No BIN | The AIMS record stays, placed by its BBL, its address, or its footprint. |

Program records never get scores. FacDB leaves out AIMS's shelters, non-shelters, and juvenile justice buildings, so their locations aren't published.

AIMS buildings whose BIN or BBL disagrees with Geosupport or PLUTO are listed for review with the other agency facility lists (see [Reviewing a draft](#reviewing-a-draft)).

## Reviewing a draft

A build's output folder has the product files at the top and two folders for QA:

| Folder | Files | What to do with them |
|---|---|---|
| top | `facilities.csv`, `facilities.shp.zip`, `facilities.gdb.zip`, `metadata.yml` | The product. |
| `qa/` | Counts by operator, oversight agency, subgroup, capacity type, facility type, and records with a location, each compared with the last release. Also record counts by source, BIN counts by subgroup, and `corrections_not_applied.csv`. | Look for big changes. |
| `review/` | `corrections.csv` | Every correction so far, and the identifiers the build found to check. Edit it and send back the whole file. |

`corrections.csv` has a row for each correction in `facdb/data/manual_corrections.csv`, and a row for each identifier the build found to check. Each row corrects one field of one record, found by its `uid`. Edit the file and send all of it back. Its `uid`, `field`, `old_value`, `new_value`, and `note` columns replace `manual_corrections.csv`. Deleting a row drops that correction.

`status` says where each row stands:

| `status` | Meaning |
|---|---|
| `applied` | The correction is in this build. |
| `not applied` | The agency's value no longer matches `old_value`. `current_value` has the agency's value now. |
| `open` | A note with no `new_value` yet. Builds skip it, so it can wait for an answer. |
| `new` | An agency BIN or BBL that disagrees with Geosupport or PLUTO, with no correction yet. |
| `record not found` | No source has this `uid` anymore. |

FacDB places agency facility lists by the agency's BINs and BBLs, so a wrong one puts the record in the wrong place. In the `new` rows, the `issues` column says what disagrees, and the columns after it show what Geosupport and PLUTO have. To correct one, fill in `new_value` and `note`. To leave a question for later, fill in only `note`. A `new` row left blank is dropped when the file comes back.

Add a row for anything else you find in `facilities.csv`, like a wrong name or address. Put the record's `uid`, the column from `facilities.csv` in `field`, its current value in `old_value`, and what it should be in `new_value`. Leave the other columns blank: the next build fills them in. The column is matched to FacDB's own name when the row is added. To drop a record, set `field` to `remove` and leave the values blank.

In the rows the build fills in, `old_value` is the value in the agency's file. A correction only applies while the agency's value still matches it, so a fixed source doesn't get overwritten.

To bring a reviewed file into the repo, run `python -m facdb.cli import_corrections <file>` from this folder. Rows keep their order in `manual_corrections.csv`, so the diff shows only what the reviewer changed.

## Important files

```bash
facilities/
├── facdb/
│   ├── data/
│   ├── geocode/
│   ├── sql/ # scripts with transformation logic
│   ├── utility/
│   ├── __init__.py
│   ├── cli.py # entry point to run build steps
│   ├── datasets.yml
│   ├── metadata.yml
│   └── pipelines.py
├── models/ # dbt models
├── seeds/ # dbt seeds, including the facility classification
├── tests/ # dbt generic tests
├── data_issues.md # known problems in source data
├── dbt_project.yml
├── README.md # this file
└── recipe.yml # list of input datasets, AKA "recipes"
```

Additionally:

[`metadata`](../../product-metadata/products/facilities/)

[`Github workflow`](https://github.com/NYCPlanning/data-engineering/blob/main/.github/workflows/facilities_build.yml) - config file used to build Facilities via Github Actions

## Links

[FacDB on Bytes](https://www.nyc.gov/site/planning/data-maps/open-data/dwn-selfac.page)  

[FacDB on OpenData](https://data.cityofnewyork.us/City-Government/Facilities-Database/ji82-xba5/about_data)

For more in-depth information on FacDB and its schema, check out its [wiki page](https://github.com/NYCPlanning/data-engineering/wiki/Product:-FacDB).

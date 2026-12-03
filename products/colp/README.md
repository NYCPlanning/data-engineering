# City Owned and Leased Properties Database

Various city authorities own or lease a large inventory of properties. This repo contains code to create a database of all city owned and leased properties, as required under Section 204 of the City Charter. The database contains information about each property's use, owning/leasing agency, location, and tenent agreements. This repo is a refactoring of the dataset found on [Bytes of the Big Apple](https://www1.nyc.gov/site/planning/about/publications/colp.page), and is currently in development.

The input data for COLP is the Integrated Property Information System (IPIS), a real estate database maintained by the Department of Citywide Administrative Services (DCAS).

## Links

[COLP on Open Data](https://data.cityofnewyork.us/d/fn4k-qyk2)
[COLP on Bytes](https://www.nyc.gov/site/planning/data-maps/open-data/dwn-colp.page)
[`/resources`](https://github.com/NYCPlanning/data-engineering/tree/main/products/colp/resources) - Look-up tables for agency abbreviations and use types

For more in-depth information on COLP, check out its [wiki page](https://github.com/NYCPlanning/data-engineering/wiki/Product:-COLP)

## IPIS use codes: FINALCOM and AGREEMENT

Each IPIS record has a primary use code plus two extra use code columns, `U-A-USE-CODE` and `U-F-USE-CODE`. COLP derives two fields from them. Both extra columns are checked, because DCAS has swapped which one holds which kind of code (see #3053).

**FINALCOM** (potential disposition)
- Does U-A or U-F contain `1600` or `1610`?
  - Yes → `D`
  - No → blank

**AGREEMENT** (city-owned property leased to someone else), checked in this order:
- Does U-A, U-F or the primary use code contain `1910`? → `L` (long-term)
- Otherwise, `1920`? → `S` (short-term)
- Otherwise, `1930`? → `M` (mixed short- and long-term)
- Otherwise → blank

A record can have both: e.g. `1610` in one column and `1910` in the other gives FINALCOM `D` and AGREEMENT `L`.

**Safety check** (`sql/check_use_codes.sql`, runs before `create_colp.sql`)
- Does U-A or U-F contain any code other than `1600`, `1610`, `1900`, `1910`, `1920`, `1930`?
  - Yes → build fails, so a change in the DCAS file gets looked at
  - No → build continues (`1900` appears occasionally and is ignored)

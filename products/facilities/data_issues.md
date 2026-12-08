# FacDB Data Issues

Known problems in FacDB's source data, with a stable ID per issue so code comments and dbt descriptions can point at one.
This file records what we see and what would settle it.
It isn't a work tracker.

Rows in agency facility lists whose BIN or BBL disagrees with PLUTO or with the row's address are listed in the build's `review/agency_bin_bbl_conflicts.csv`.
This file covers what that table can't find.

## Status vocabulary

| Status | Meaning |
|---|---|
| **Open** | Unexplained, or explained but undecided. Needs work or a decision. |
| **Accepted** | Understood and deliberately not changing. |
| **Watch** | Was resolved, can recur. Check each release. |

**Last verified** is the product version the entry was last checked against.

## Index

| ID | Source | Issue | Status | Last verified |
|---|---|---|---|---|
| [FACDB-01](#facdb-01) | `dsny_facilities` | A facility type is misspelled | Open | 27v1 |
| [FACDB-02](#facdb-02) | `dsny_facilities` | Brooklyn 5 garage's location differs from DSNY's Open Data | Open | 27v1 |
| [FACDB-03](#facdb-03) | `dohmh_facilities` | Leased and new sites have no borough, BBL or BIN | Open | 27v1 |
| [FACDB-04](#facdb-04) | `hra_facilities` | Brownsville Multi Service Center may not be open yet | Open | 27v1 |
| [FACDB-05](#facdb-05) | `dot_facilities` | Bridge houses have no BBL or address, and 3 have no location | Open | 27v1 |
| [FACDB-06](#facdb-06) | `nycdoc_corrections` | DOC's website lists 2 Rikers jails that DOC says are closed | Open | 27v1 |
| [FACDB-07](#facdb-07) | `acs_facilities` | Some leases have ended, and some BBLs and ZIP codes are wrong | Open | 27v1 |

## FACDB-01

DSNY's list (version `20260928`) spells one facility type "Roosevelt Island Automatic Vaccum Assisted Collection".
FacDB publishes DSNY's facility types as they're sent, so the misspelling is in FACTYPE.

**What would settle it:** DSNY correcting the spelling in its next list.

## FACDB-02

DSNY's list (version `20260928`) and the DSNY Garages dataset on Open Data (`dsny_garages`) disagree about the Brooklyn 5 garage.

| Source | 606 Milford St | 525 Johnson Ave |
|---|---|---|
| `dsny_garages` 20260912 | Brooklyn 5 garage | not listed |
| `dsny_garages` 20261031 onward | not listed | Brooklyn 5 garage |
| DSNY's list 20260928 | Brooklyn 5 Garage | Derelict Vehicle Operations |

Either the garage moved after DSNY filled out the list, or the Open Data change is wrong.
FacDB follows DSNY's list.
FacDB doesn't read `dsny_garages`, but it's still archived each week, so later changes to it can be compared against DSNY's list.

**What would settle it:** DSNY confirming where Brooklyn 5 is based.

## FACDB-03

DOHMH's list (version `20261105`) gives only a name and street address for its 15 leased sites and for 3 new owned sites.
There's no borough, ZIP code, BBL or BIN, so FacDB can't geocode them as sent.
`manual_corrections.csv` assigns each one a borough before geocoding.
A borough was assigned when PLUTO, COLP or another FacDB source has the address in only one borough, or when the house number has a Queens-style hyphen.
Two are uncertain:

| Site | Address | Assigned | Why it's uncertain |
|---|---|---|---|
| 215 Lexington Avenue | 215 Lexington Avenue | Manhattan | PLUTO has the address in Manhattan (an office building) and Brooklyn (a house) |
| EHACE | 161-169 110th Street | Manhattan | No East or West. PLUTO's only match is 161 East 110th Street. |

**What would settle it:** DOHMH sending its list in the agency facility inventory template, with a BBL and BIN for every site.

## FACDB-04

HRA's list (version `20260723`) says the Brownsville Multi Service Center (AIMS 1953) is under construction by DDC, with substantial completion expected in the third quarter of 2026.
FacDB includes it, since that date has passed.

**What would settle it:** HRA confirming the center has reopened.

## FACDB-05

DOT's portfolio (version `20260224`) lists 34 bridge houses with no BBL, and with the bridge's name where the address goes ("Pulaski Bridge").
FacDB takes their locations from `dot_bridgehouses` (version `20240805`), matched on DOT's site ID.
3 bridge houses aren't in that file, so they have no location:

| Site ID | Name |
|---|---|
| BK.Z17 | Pulaski Bridge |
| QN.Z24 | Hunters Point Bridge |
| QN.Z26 | Q1 Under Pulaski Bridge |

`dot_bridgehouses` also has 3 site IDs the portfolio doesn't (BK.Z10, QN.Z10, QN.Z11).
FacDB follows the portfolio, so those aren't published.

**What would settle it:** DOT adding a BBL or coordinates for bridge houses to its portfolio.

## FACDB-06

DOC's facility status list (version `20260803`) says the Anna M. Kross Center (AMKC) and North Infirmary Command (NIC) are closed and transferred to DCAS.
DOC's facility locations page still lists both (`nycdoc_corrections` version `20261109`).
FacDB follows DOC's list.
`manual_corrections.csv` removes both records.

Those removals are keyed on the scraped rows.
If DOC edits either row on its website, the removal stops applying and the record comes back.
The build lists removals that didn't apply in `corrections_not_applied`.

DOC's list also has 11 Rikers support buildings (a freezer, laundry, power house and others).
It gives them no address or lot, so FacDB doesn't include them.

**What would settle it:** DOC removing AMKC and NIC from its facility locations page.

## FACDB-07

ACS's buildings list (version `20260803`) has problems FacDB doesn't fix.

Three leases ended before this release, and a fourth ends in December 2026:

| Address | Lease ends |
|---|---|
| 66 John Street | 2026-06-14 |
| 55 West 125th Street | 2026-08-31 |
| 1274 Bedford Avenue | 2026-11-30 |
| 1775 Grand Concourse | 2026-12-19 |

FacDB includes all four, since they're on ACS's list.

Some blocks, lots and ZIP codes don't match the address.
FacDB places these records by ACS's BBL when Geosupport recognizes it, and `review/agency_bin_bbl_conflicts.csv` lists the disagreements.
`manual_corrections.csv` fixes a borough code that contradicts ACS's own borough column, and a misspelled street name.
FacDB geocodes by borough, so the wrong ZIP codes don't move any record.

ACS's list also has non-secure detention and limited secure placement sites.
FacDB doesn't publish them.

**What would settle it:** ACS confirming which leases are still active, and correcting the BBLs `review/agency_bin_bbl_conflicts.csv` lists.

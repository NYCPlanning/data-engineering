# FacDB Data Issues

Known problems in FacDB's source data, with a stable ID per issue so code comments and dbt descriptions can point at one.
This file records what we see and what would settle it.
It isn't a work tracker.

Rows in agency facility lists whose BIN or BBL disagrees with PLUTO or with the row's address are listed in the build's `qc_agency_identifiers` export.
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

# KPDB Data Issues

Known defects in the KPDB build, its source data, and its corrections files. One entry per
issue, with a stable ID so code comments, dbt descriptions and issues can point at it and stay
valid as this file is reordered.

Most of what follows comes from `corrections_reference`, the review table that says whether each
correction took effect in `kpdb`.

## Status vocabulary

| Status | Meaning |
|---|---|
| **Open** | Unexplained, or explained but undecided. Needs work or a decision. |
| **Accepted** | Understood and deliberately not changing. |
| **Watch** | Was resolved, can recur. Check each release. |

**Last verified** is the build the entry was last checked against, not when it was written. If
it is stale, treat the entry as a hypothesis rather than a finding.

**Evidence** on each entry says how far it was actually confirmed: *measured* (run against
build data), *read* (established by reading the SQL), or *inferred* (deduced from intermediate
output, not yet confirmed directly).

## Index

| ID | Area | Issue | Status | Last verified |
|---|---|---|---|---|
| [KPDB-COR-01](#kpdb-cor-01) | Corrections | Most `corrections_main` rows never apply | Open | 2026 dev build |
| [KPDB-COR-02](#kpdb-cor-02) | Corrections | `apply_correction` reports corrections to missing records as applied | Open | 2026 dev build |
| [KPDB-COR-03](#kpdb-cor-03) | Corrections | Some `corrections_project` rows don't hold in `kpdb` | Open | 2026 dev build |
| [KPDB-DOB-01](#kpdb-dob-01) | DOB matching | An unreviewed DOB record matched to two projects counts in both | Open | 2026 dev build |
| [KPDB-ZAP-01](#kpdb-zap-01) | ZAP | Projects in `zap_record_ids` dropped for having no geometry | Open | 2026 dev build |

"2026 dev build" is the `dm-kpdb-2026` build of 2026-11-29: ZAP 20261109, `dcp_housing` 26Q2, and
corrections from `edm-private` folder `20261129`.

## Corrections

### KPDB-COR-01

**Most `corrections_main` rows never apply** · Open · Last verified 2026 dev build · Evidence:
measured

1,097 of the 1,379 rows in `corrections_main.csv` aren't in effect:

| Reason | Rows |
|---|---|
| record not in kpdb | 901 |
| old_value does not match | 182 |
| no geometry | 11 |
| field not correctable | 3 |

The 901 cover 803 records, and none of those records are in `combined` on this build or on
main's nightly build. They're corrections to records that left the source data in earlier
rounds. Of the other 194 rows, 189 also fail on main's nightly build, so the 2026 data update
broke very few corrections. The file has been accumulating stale rows across rounds because no
report showed them (see [KPDB-COR-02](#kpdb-cor-02)).

**What would settle it:** the Housing team reviews the stale rows and drops them from the file.
That cuts it by about two-thirds and leaves the real failures visible.

### KPDB-COR-02

**`apply_correction` reports corrections to missing records as applied** · Open · Last verified
2026 dev build · Evidence: measured

`correction` in `sql/_procedures.sql` compares the record's current value to `old_value`. When
the record doesn't exist, the current value is null, so a blank `old_value` matches. The
`UPDATE` then changes no rows, and the correction is logged in `corrections_applied`. Nearly all
of the 901 "record not in kpdb" rows in [KPDB-COR-01](#kpdb-cor-01) have a blank `old_value` and
were logged this way.

`corrections_reference` already reports these as not applied, so reviewers see the right
answer there. `corrections_applied` is still exported in `review.zip` and still says otherwise.

**What would settle it:** have `correction` check that the record exists before comparing, or
drop `corrections_applied` and `corrections_not_applied` from the export in favor of
`corrections_reference`.

### KPDB-COR-03

**Some `corrections_project` rows don't hold in `kpdb`** · Open · Last verified 2026 dev build ·
Evidence: measured (outcome), cause not traced

17 records from `corrections_project` end up somewhere other than where their correction puts
them:

| Reason | Records |
|---|---|
| not in match project | 8 |
| project has other records | 6 |
| split from other listed records | 3 |

Two checked directly in `kpdb`: `2019M0352` (combine with `8f94679748fef563dd4f2c6496533f12`) is
in project 105 and its match is in 969. `2019M0215` (reassign with `2019M0185`) is in project
108 and its match is in 109.

Some of these come from rows that contradict each other. `P2011R0038` is listed for "combine with
`P2014R0149`" and also, together with `P2014R0149`, for "reassign to its own project". Both rows
say the two records belong together, but they end up in different projects. `2019M0352` is
listed twice.

`correct_projects.sql` applies every `reassign` row, then every `combine` row, each against the
result of the ones before.

**What is still open:** which step separates these records. Until that's known, it isn't clear
whether the fix is in the corrections file, the build, or both.

## DOB matching

### KPDB-DOB-01

**An unreviewed DOB record matched to two projects counts in both** · Open · Last verified 2026
dev build · Evidence: measured

A DOB record that overlaps more than one project is flagged `dob_multimatch` in `review_dob`.
If no `corrections_dob` row resolves it, the build adds it to every project it matched, so its
units count once per project. On the 2026 dev build, 41 DOB records are in two projects, adding
3,145 net units. None of them have a `corrections_dob` row. `unique_kpdb_record_id` warns on
these but doesn't fail the build until there are more than 250
(`max_duplicate_project_records`).

The 41 are mostly expected on a first round after bumping `dcp_housing`: new DOB jobs nobody
has reviewed yet. The defect is the default. An unresolved match is counted twice instead of
being held out.

**What would settle it:** the Housing team resolves the 41 this round. Separately, decide
whether an unresolved multimatch should be counted in neither project, or in one chosen by rule,
until it's reviewed.

## ZAP

### KPDB-ZAP-01

**Projects in `zap_record_ids` dropped for having no geometry** · Open · Last verified 2026 dev
build · Evidence: measured

102 of the 2,463 IDs in `zap_record_ids` aren't in `kpdb` because their record has no geometry
(`review_no_geometry`). `review_zap_projects` shows the same thing, but only for projects with a
date in the last three years.

**What is still open:** whether these need geometry corrections, or should come off the list.

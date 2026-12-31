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
| [KPDB-DOC-01](#kpdb-doc-01) | Docs | Docs and build disagree about projects and corrections | Open | 2026 dev build |
| [KPDB-DOB-01](#kpdb-dob-01) | DOB matching | An unreviewed DOB record matched to several projects counts in each | Open | 2026 project corrections build |
| [KPDB-ZAP-01](#kpdb-zap-01) | ZAP | Projects in `zap_record_ids` dropped for having no geometry | Open | 2026 geometry build |
| [KPDB-PHS-01](#kpdb-phs-01) | Phasing | Docs and build disagree about which records get phasing | Open | 2026 exports build |
| [KPDB-PRJ-01](#kpdb-prj-01) | Projects | Clustering keeps records together after dropping the record that linked them | Open | 2026 geometry build |
| [KPDB-AGG-01](#kpdb-agg-01) | Aggregation | Future neighborhood studies put all their units in one census tract | Open | 2026 whitelist build |

"2026 dev build" is the `dm-kpdb-2026` build of 2026-11-29: ZAP 20261109, `dcp_housing` 26Q2, and
corrections from `edm-private` folder `20261129`.

"2026 exports build" is the `dm-kpdb-exports` build of 2026-12-01: ZAP 20261130, with the same
`dcp_housing` and corrections.

"2026 geometry build" is the `dm-kpdb-2026` build of 2026-12-14: ZAP 20261214, `dcp_housing` 26Q2,
and corrections from `edm-private` folder `20261213`.

"2026 whitelist build" is the `dm-kpdb-2026` build of 2026-12-16: ZAP 20261214, `dcp_housing` 26Q2,
and corrections from `edm-private` folder `20261215`.

"2026 project corrections build" is the `dm-kpdb-2026` build of 2026-12-31: ZAP 20261230,
`dcp_housing` 26Q2, and corrections from `edm-private` folder `20261223`.

## Aggregation

### KPDB-AGG-01

**Future neighborhood studies put all their units in one census tract** · Open · Last verified
2026 whitelist build · Evidence: measured

`longform_by_boundary` splits a large area's units across the boundaries it covers, but keeps
only boundaries that hold at least 10% of the area. A study area spread over many tracts has less
than 10% in each, so it matches none. The fallback then puts every unit in the tract it overlaps
most.

On the 2026 whitelist build, 8 future studies fall back to one tract:

| Study | Units |
|---|---|
| `south-of-prospect-park` | 10,000 |
| `western-queens-med-low-density` | 3,800 |
| `mn08-midblocks` | 3,758 |
| `western-queens-corridor-study-area` | 3,600 |
| `mn07-avenues` | 2,457 |
| `mn08-avenues` | 1,841 |
| `bk10-corridors` | 1,714 |
| `mn07-midblocks` | 1,482 |

The same 8 studies split normally across NTAs, community districts and CDTAs, because each has at
least 10% in one or more of them. School districts weren't checked.

**What would settle it:** decide with the Housing team how study units should spread across
tracts. One option is to split by area share when no boundary reaches 10%.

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
2026 whitelist build · Evidence: measured

`correction` in `sql/_procedures.sql` compares the record's current value to `old_value`. When
the record doesn't exist, the current value is null, so a blank `old_value` matches. The
`UPDATE` then changes no rows, and the correction is logged in `corrections_applied`. Nearly all
of the 901 "record not in kpdb" rows in [KPDB-COR-01](#kpdb-cor-01) have a blank `old_value` and
were logged this way.

On the 2026 whitelist build, 927 of the 1,111 rows in `corrections_applied` are for records that
aren't in `kpdb`.

`corrections_reference` reports these as not applied. It's the only correction report exported,
so reviewers no longer see the wrong answer. The build still logs them as applied, and
`corrections_reference` reads that log.

**What would settle it:** have `correction` check that the record exists before comparing.

### KPDB-COR-03

**Some `corrections_project` rows don't hold in `kpdb`** · Open · Last verified 2026 dev build ·
Evidence: measured

12 records named in `corrections_project` end up somewhere other than where their correction
puts them. There are four causes. Three are in `correct_projects.sql`, and one is in the file.

| Cause | Records | Units effect, published 2026-10-01 |
|---|---|---|
| A. `combine` of two records already in one cluster deletes the cluster | `P2011R0038`, `P2014R0149`, `2019R0150` | 0 |
| B. `combine` with a comma-separated list deletes the match's cluster | `P2015R0071`, `P2014R0246`, `P2015R0072` | 0 |
| C. a correction can't act on a record that isn't in a cluster | `2019M0352` + `8f94679748fef563dd4f2c6496533f12`, `P2014R0032` + `P2007R0363` | +330 overcounted |
| D. rows contradict each other | `2019M0215`, `2019M0453`, `2020K0316`, `2020M0414`, `P2007R0109` | not measured. These records have 51 gross units between them. |

**A.** `apply_combine` deletes the cluster holding the match record, then adds the merged list
to the cluster holding the other record. When both are already in one cluster, the delete
removes it and the update matches nothing. Every record in it falls out, and
`project_record_ids.sql` adds each back as a project of one. Here a `reassign` row had already
put all three records together before a `combine` row named two of them.

**B.** `apply_combine` doesn't split comma-separated lists the way `apply_reassign` does. The
whole string never matches a record, so only the delete runs. Here it deleted `P2015R0072`,
which an earlier row had made a cluster of one.

**C.** Corrections act on `_project_record_ids`, the overlap clusters, before DOB records are
attached and before projects of one exist. None of these four records overlaps another non-DOB
record, so none is in a cluster, and the `combine` rows do nothing. A `reassign` row with no
match record would work: it starts a new cluster from the records it lists, whether or not
they're in one. The docs say corrections work on projects (see [KPDB-DOC-01](#kpdb-doc-01)). The duplicated `2019M0352` row is harmless.

`2019M0352` (ZAP, 323 gross units) and planner-added `8f94679748fef563dd4f2c6496533f12` (370) are
in separate projects in the published release, so the 370 planner-added units count in full. As
one project, the DOB record matched to `2019M0352` would absorb all but 40 of them.

**D.** These records are each named in two rows that disagree, like "reassign with `2019M0185`"
and "reassign to its own project". All `reassign` rows run before all `combine` rows, and the
`reassign` loop has no `ORDER BY`, so which row wins depends on how Postgres stores the table.
21 records are named in more than one row.

Units effects come from rerunning `dedup_units.py`'s rule on the published `kpdb.csv` with the
records grouped as the file intends. The rerun reproduces the published `units_net` for every
record in a multi-record project.

**What would settle it:** in the build, have `apply_combine` do nothing when both records already
share a cluster, split comma-separated lists, and loop over rows in file order. Housing resolves
the rows behind D. C needs a decision about what corrections can group (see
[KPDB-DOC-01](#kpdb-doc-01)).

## Docs

### KPDB-DOC-01

**Docs and build disagree about projects and corrections** · Open · Last verified 2026 dev build
· Evidence: read

Where the README or wiki and the code differ. Which one is intended is open for each, so neither
gets changed until it's decided.

| Docs say | Build does |
|---|---|
| Corrections work on projects (README "Concepts") | `combine` rows, and `reassign` rows with a match record, act on overlap clusters only, so they can't group a record outside one ([KPDB-COR-03](#kpdb-cor-03) C). A `reassign` row with no match record can. |
| A record that matches nothing becomes a project by itself (README, wiki) | true for non-DOB records only. An unmatched DOB record gets no project. Its units are the same either way. |
| Neighborhood Study Rezoning Commitments aren't deduplicated (README) | they're ranked 6th in `dedup_units.py`. They're left out of the overlap step, so only a correction can group them. One is grouped this way: `26395b093158a0ab5c2b88bbfe0a5c14`, with `2019K0208`. |
| Within a project, units only get counted once (README "Concepts") | records from the same source don't reduce each other's units. In the 26 projects made of several records from one source and no DOB records, all 2,305 gross units count. |

All the definitions of "project" in the docs agree that it means records describing the same
development, grouped so their units count once.

**What is still open:** confirming with the Housing team whether corrections should be able to
group records that don't overlap, and whether records from the same source in one project
should reduce each other's units. [Project types](project_types.md) has examples of each kind
of project.

## DOB matching

### KPDB-DOB-01

**An unreviewed DOB record matched to several projects counts in each** · Open · Last verified 2026
project corrections build · Evidence: measured

A DOB record that overlaps more than one project is flagged `dob_multimatch` in `review_dob`.
If no `corrections_dob` row resolves it, the build adds it to every project it matched, with all
of its units in each. `unique_kpdb_record_id` warns on these but doesn't fail the build until
there are more than 250 (`max_duplicate_project_records`).

On the 2026 project corrections build, 13 DOB records are each in two projects, down from 41 on
the 2026 dev build. Their units add up to 1,185, but that isn't how much they inflate the total.
`dedup_units.py` takes a DOB record's units out of the other records in its project. When the
DOB record leaves a project, those records get the units back. Keeping each of the 13 in just
one of its projects lowers total `units_net` by 0 to 697, depending on which project each keeps.

Nearly all of that range comes from seven 99-unit DOB jobs (`M01338581`, `M01338583`,
`M01338590`, `M01338597`, `M01338604`, `M01338609` and `M01338614`). They're in both the 1800 Park Ave transit easement project (`2019M0454`, no units of its own)
and the East Harlem neighborhood study project (`east-harlem`). If they leave East Harlem, its
records take the units back and the total barely changes. If they leave 1800 Park Ave, nothing
takes back their 693 units.

Three of the 13 (`B01364772`, `Q01118133`, `Q01285608`) are new on this build. The 12/23
`corrections_project` rows split up projects those jobs used to share. Keeping each of them in
one project doesn't change the total. Two `corrections_dob` rows name `S00855679`, but both name
projects it's no longer in, so neither applies.

The defect is the default. An unresolved match counts in full in every project it matched, not
once.

**Options** for the default, still undecided:

| Option | How | Tradeoff |
|---|---|---|
| Housing resolves each | `corrections_dob` `remove` rows, one for each project a DOB record doesn't belong to | Exact, but manual every round, and each `dcp_housing` update brings new matches. |
| Hold out | An unresolved match counts in no project until it's reviewed | Never counts twice, but leaves those units out until someone reviews them. |
| Pick by rule | For example, the project it overlaps most, still flagged `dob_multimatch` | Counts once and repeats from build to build, but can pick the wrong project. `corrections_dob` can override it. |
| Leave it | Today's default | Simplest. The total stays up to 697 units high on this build. |

**What would settle it:** choosing one of the options above. Any of the last three can still
take `corrections_dob` rows for the records the Housing team does review.

## Phasing

### KPDB-PHS-01

**Docs and build disagree about which records get phasing** · Open · Last verified 2026 exports
build · Evidence: measured

95,607 of 1,079,891 net units have no phasing (`future_units_without_phasing`):

| Records | Count | Units | Docs say | Build does |
|---|---|---|---|---|
| DOB partially completed jobs | 4 | 1,011 | nothing | no phasing |
| Neighborhood Study Rezoning Commitments | 12 | 4,686 | shares given, or within 5 years for ENY and East Harlem | the source has 0 for every share. `phasing_known` is still 1. |
| DCP Planner-Added Projects | 5 | 866 | not listed | the source leaves every share blank. `phasing_known` is still 1. |

Inactive DOB jobs (filed, approved, or permitted) are another 89,044 units without phasing. The
README used to put them in 5 to 10 years. The Housing team confirmed that no phasing is intended,
and the README now says so.

Uncertain timing units from future neighborhood studies also count as without phasing.
`uncertain_timing` keeps them separate.

**What is still open:** with the Housing team, what partially completed jobs should get, and
whether the commitment and planner-added records need shares in their source files.

## Projects

### KPDB-PRJ-01

**Clustering keeps records together after dropping the record that linked them** · Open · Last
verified 2026 geometry build · Evidence: measured

`_project_record_ids.sql` groups non-DOB records in two steps. `ST_CLUSTERDBSCAN` first chains
together every record whose geometry touches another. Then each record stays only if it overlaps
the area shared within its cluster. A record that fails becomes its own project. The rest of the
cluster stays one project even when the dropped record was the only thing connecting them.

On the 2026 geometry build, 3 projects have records that don't connect by geometry. Each was
chained through a record that ended up in another project:

| Project | Chained through | Records joined without touching |
|---|---|---|
| Willets Point and Innovation QNS | `2023Q0255` | `2024Q0303`, `2026Q0128`, `2026Q0460` (Astoria Cove, no units) |
| East Harlem | `2019M0185` | not checked |
| `2019M0253` and others | `P2017M0157` | not checked |

The East Harlem and `2019M0253` projects also have `corrections_project` rows, which may be what
holds them together. Two of the three chaining records have parts more than 20,000 feet apart.
`review_project_links` lists these projects (`geometry_groups` above 1, with `linked_through`).

**What would settle it:** after dropping records, split each cluster into the groups that still
connect, then compare projects and units against this build.

## ZAP

### KPDB-ZAP-01

**Projects in `zap_record_ids` dropped for having no geometry** · Open · Last verified 2026
geometry build · Evidence: measured

151 of the 2,467 IDs in `zap_record_ids` aren't in `kpdb` because their record has no geometry
(`review_no_geometry`). A ZAP record's geometry comes only from its lots in `dcp_projectbbls`
joined to PLUTO. 49 of the 151 have lots in ZAP, but none of those lots are in the PLUTO version
the build uses. Until this build, those 49 took their geometry from the previous KPDB release. `zap_record_ids_reference` shows the same thing in
`not_in_kpdb_reason`.

**What is still open:** whether these need geometry corrections, or should come off the list.

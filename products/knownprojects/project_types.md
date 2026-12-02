# KPDB Project Types

The kinds of records that go into KPDB, and the kinds of projects the build makes from them.
A project is a set of records grouped so their units count once (see "Concepts" in the [README](README.md)).

Projects are described two ways here:

- **Anchor:** what holds the project together, and so what "project" means for it.
- **Composition:** how many records it has, and from which sources.

The anchor decides how dedup treats a project's units, so it's the more useful of the two.

Counts and examples are from the `dm-kpdb-2026` build of 2026-12-14: ZAP 20261214, `dcp_housing` 26Q2, and agency files and corrections from `edm-private` folder `20261213`.
To get them for another build, run the analyses:

```bash
dbt show --select project_anchors --limit 20
dbt show --select project_types --limit 20
```

## Record types

One record is one row of a source, after the build has cleaned it.
Records describe either a **site**, meaning one development, or an **area** that many developments fall in.

| Source | Records | Scale | Grouped with other records | Dedup rank | Gross units | Net units |
|---|---|---|---|---|---|---|
| DOB | 90,349 | site | matched to projects, 4,265 records | 1 | 837,723 | 837,723 |
| DCP Application (ZAP) | 2,361 | site, or area if DCP filed it (14) | clustered, 1,789 records | 4 | 288,951 | 189,545 |
| DCP Planner-Added Projects | 58 | site | clustered, 20 records | 8 | 38,947 | 20,979 |
| HPD RFPs | 46 | site | clustered, 31 records | 2 | 9,511 | 4,078 |
| Future Neighborhood Studies | 34 | area | never | none | 138,175 | 138,175 |
| Neighborhood Study Rezoning Commitments | 30 | site | only by a correction, 1 record | 6 | 7,341 | 7,111 |
| EDC Projected Projects | 17 | site | clustered, 14 records | 3 | 9,082 | 2,886 |
| Neighborhood Study Projected Development Sites | 13 | area | clustered, all 13 | 7 | 92,238 | 8,870 |
| Empire State Development Projected Projects | 4 | site | clustered, none so far | 5 | 5,847 | 5,847 |

Units are summed once per record, even for a DOB record in more than one project.
Dedup rank comes from `dedup_units.py`.
Within a project, each record keeps its gross units minus the net units of records ranked above it, and never goes below 0.

- **DOB:** one DOB job filing. DOB records aren't clustered. They're matched to non-DOB records by location and date, and a DOB record that matches nothing stays out of any project.
- **ZAP:** one land use application, almost always for one site. ZAP's `applicanttype` marks the ones DCP filed: their median size is 39 acres, against 0.3 for private applications. 11 of the 14 in `kpdb` are area rezonings, like the Jamaica Neighborhood Plan (`2023Q0381`, 601 acres). The other 3 are single sites that the anchor rule still counts as areas: `P2014M0257` (550 Washington St), `2025X0299` (1941-59 Jerome Avenue FRESH), and `2023R0157` (SD Murray Street).
- **HPD RFPs:** one request for proposals. A record can combine several rows of HPD's file.
- **Neighborhood study projected development sites:** despite the name, each record is one adopted study's whole rezoning area, with the study's projected units. Median 197 acres.
- **Future neighborhood studies:** one study that hasn't been adopted, as an area. They're left out of clustering, so each one is a project by itself and keeps its gross units.
- **Rezoning commitments:** site-sized records (median 0.75 acres) from neighborhood studies. They're left out of clustering like future studies, but ranked in dedup, so a correction can group one.

## Anchors

The anchor is what holds a project together.
Each project has one, checked in this order:

```text
Is the record in a project?
├── no, it's a DOB record that matched nothing ........... unmatched DOB
└── yes. Does the project have an area record?
    ├── yes .............................................. area
    └── no. Do all its non-DOB records overlap each other?
        ├── yes, or there's only one ..................... site
        └── no ........................................... linked
```

| Anchor | Projects | Non-DOB records | DOB records | `units_net` | Non-DOB gross → net |
|---|---|---|---|---|---|
| unmatched DOB | not a project | 0 | 86,084 | 696,653 | |
| site | 2,176 | 2,405 | 3,507 | 262,909 | 255,325 → 170,954 |
| area | 56 | 124 | 761 | 238,847 | 297,976 → 193,982 |
| linked | 7 | 34 | 46 | 19,950 | 36,791 → 12,555 |

The last column shows how much dedup removes from each anchor's non-DOB records.

### Unmatched DOB

A DOB job with no other record at its location and time.
It's its own site, and its units count in full.
Most KPDB units are here.

### Site

One development.
Either a single non-DOB record, or several that overlap each other, like a ZAP application and the HPD RFP for the same building.
DOB jobs matched to it are the development being built, so subtracting their units is the point of dedup.

A site can have many DOB jobs when one development is built as many small buildings.
30 site projects have 10 or more.
The largest is a Staten Island ZAP pair, `2021R0447` and `P2003R0060`, with 61 DOB jobs and 302 DOB units.

### Area

A projection for an area, plus the records inside it.
A neighborhood study or one of DCP's own ZAP applications overlaps every site record and DOB job in its area, so they all join one project.

Here "project" means "the area's projection, minus what's already known inside it."
That's different from one development, and dedup behaves differently:

- **The area record shrinks as the area builds out.** East New York's study projects 7,042 units. Its project has 286 DOB jobs with 7,882 units, so the study ends at 0.
- **Site records inside the area are reduced by the whole area's DOB jobs, not just their own.** In East Harlem, Timbale Terrace (`2022M0258`, 341 units) and the HPD RFP Tahl Propp (`058eb7ca5f2dd1b9530c7d0587106928`, 567) both end at 0, against 101 DOB jobs across the area. The same happens to `2023K0248` (851 units) in Gowanus.
- **One area can collect many site records.** Jamaica's project has the study, the Jamaica Neighborhood Plan, 11 other ZAP applications, an HPD RFP, and 56 DOB jobs.

Future neighborhood studies are areas too, but they're never clustered, so each is an area project by itself.
34 of the 56 area projects are future studies.

Examples:

- `jamaica`, `2023Q0381`, 11 other ZAP, `f6df7e3f999ebf5969223a661be43d86` + 56 DOB
- `east-new-york`, `2020K0316` + 286 DOB
- `east-harlem`, `2020M0414`, `2022M0258`, `2024M0112`, `058eb7ca5f2dd1b9530c7d0587106928`, `a1481df31fd53dfa4d7e0ab0c0920dac` + 101 DOB
- `gowanus`, `16fab46d95082c4e91d8c31b76dcdc24`, `2023K0248`, `2023K0276`, `2023K0286`, `2024K0415`, `2025K0418` + 90 DOB
- `western-queens-m-to-r-ibzs` (future study, alone)

### Linked

Several site records, some of which don't overlap each other.
They're grouped through a chain of overlaps, or by a correction.
Dedup then treats them as one development, so records ranked lower lose units to records that may be a different development.

A linked project isn't always wrong:

- **Greenpoint Landing** (`2019K0219`, `2019K0398`, `2020K0443`, `2021K0402`, `P2012K0231`, `P2016K0322`, `P2018K0234`, `8263772d29f3cf40aa7e76a804462164` + 7 DOB) is one large development whose parcels don't all touch. Non-DOB units go from 11,707 to 3,351.
- **Central Park East Estates** (`P2001R0247`, `2023R0267`, `2023R0420` + 17 DOB) is a Staten Island subdivision and two later applications inside it.
- **Willets Point, Innovation QNS, and Astoria Cove** is wrong. One of the six parts of `2023Q0253` (Innovation QNS, in Astoria) is a 1.3-acre piece at Willets Point, about 4 miles away. That links the two developments. Innovation QNS (`2021Q0106`) goes from 3,655 units to 446, mostly against Willets Point's EDC records. How the Astoria Cove records (`2024Q0303`, `2026Q0128`, `2026Q0460`) joined is unexplained: none of them overlaps the other records.

Linked projects are the ones to review by hand.
There are only 7, but they hold 36,791 gross non-DOB units.

## Composition

```text
How many non-DOB records are in the project?
├── one
│   ├── no DOB records ................................... 1. one record
│   └── with DOB records ................................. 2. one record + DOB
└── several. From how many sources?
    ├── one source
    │   ├── no DOB records ............................... 3. several records, one source
    │   └── with DOB records ............................. 4. several records, one source + DOB
    └── several sources
        ├── no DOB records ............................... 5. several sources
        └── with DOB records ............................. 6. several sources + DOB
```

| Type | Projects | Records | `units_net` | Share of units |
|---|---|---|---|---|
| unmatched DOB | not a project | 86,084 | 696,653 | 57.2% |
| no geometry | not in kpdb | 587 | 26,535 | not counted |
| 1. one record | 695 | 695 | 251,068 | 20.6% |
| 2. one record + DOB | 1,349 | 4,376 | 94,090 | 7.7% |
| 3. several records, one source | 26 | 57 | 2,337 | 0.2% |
| 4. several records, one source + DOB | 122 | 761 | 33,881 | 2.8% |
| 5. several sources | 11 | 23 | 13,803 | 1.1% |
| 6. several sources + DOB | 36 | 965 | 126,527 | 10.4% |

Shares are of the 1,218,359 `units_net` in `kpdb`.
Records count a DOB record once for each project it's in.

How corrections and other complications are spread across the types, in number of projects:

| Type | A record is named in `corrections_project` | A DOB record was added by `corrections_dob` | A DOB record is also in another project | A record was collapsed from several source rows |
|---|---|---|---|---|
| 1. one record | 54 | 0 | 0 | 7 |
| 2. one record + DOB | 69 | 1 | 26 | 0 |
| 3. several records, one source | 5 | 0 | 0 | 0 |
| 4. several records, one source + DOB | 23 | 3 | 2 | 0 |
| 5. several sources | 0 | 0 | 0 | 0 |
| 6. several sources + DOB | 8 | 0 | 5 | 8 |

Being named in `corrections_project` means some row of the file lists one of the project's records.
It doesn't mean the correction is what made the project look the way it does.

### Records outside any project

**Unmatched DOB:** see [Anchors](#unmatched-dob).
Examples: `301327605`, `401171245`, `320494023`, `500640844`, `Q01292334`

**No geometry:** a record from any source that reaches the build without a geometry.
It's dropped from `kpdb` and listed in `review_no_geometry`.
Sources: DOB 463, ZAP 102, HPD RFPs 17, EDC 5.
Examples: `402518637`, `P2005R0199`, `X01285009`, `Q01003921`, `401952721`

### 1. One record

A single non-DOB record with no DOB records.
Nothing overlapped it, the overlap step's second pass split it off, a correction moved it into a project of its own, or its source is left out of clustering.

Sources: ZAP 572, planner-added 38, NS future study 34, NS commitment 29, HPD RFP 15, ESD 4, EDC 3.

Examples: `2024M0223`, `2021M0117`, `9b0402dbede6ed6c9ec07dcf84d0d1a9`, `western-queens-m-to-r-ibzs`, `2021R0227`

### 2. One record + DOB

A single non-DOB record with the DOB records matched to it.
This is the most common project.

Sources: ZAP 1,338, planner-added 6, EDC 3, HPD RFP 2.
The largest is `2021R0204` with 53 DOB records.

Examples: `P2006R0062` + 2 DOB, `2023X0300` + 3 DOB, `P2016M0133` + 1 DOB, `P2000R0255` + 1 DOB, `P2003R0035` + 4 DOB

### 3. Several records, one source

Several records from the same source, with no DOB records.
Records from the same source don't reduce each other's units: `dedup_units.py` only subtracts sources ranked higher.
So all 57 records here keep their gross units, 2,337 in total.

Sources: ZAP 25, HPD RFP 1.
The largest is 5 ZAP records: `P2002R0235`, `P2003R0423`, `P2005R0046`, `P2007R0347`, `P2009R0148`.

Examples: `P2008M0381` + `P2012M0045`, `2019R0203` + `P2017R0344`, `P2012R0015` + `P2015R0467`, `2018K0376` + `2021K0371`, `2019K0122` + `2022K0459`

### 4. Several records, one source + DOB

Type 3 with DOB records matched.
The DOB records reduce the others' units, but the non-DOB records still don't reduce each other.

Sources: ZAP 121, EDC 1.
The largest is `2021R0447` and `P2003R0060` with 61 DOB records.

Examples: `P2002R0347` + `P2010R0202` + `P2018R0326` + 1 DOB, `2025M0265` + `2025M0376` + 1 DOB, `P2003R0183` + `P2007R0044` + `P2011R0164` + 11 DOB, `P2010X0051` + `P2013X0058` + 2 DOB

### 5. Several sources

Records from more than one source, with no DOB records.
The highest-ranked source keeps its units, and the others are reduced by them.

Sources: planner-added + ZAP 7, HPD RFP + ZAP 3, EDC + ZAP 1.
The largest is `2020K0214`, `2020K0387`, `cd27f5abcb0884c00e0f3489d9853b90`.

Examples: `2022K0301` + `3ec24c8082cb2c840c2c46ef749f10ff`, `2023M0213` + `e57b77025babc265625c1a04487b98f8`, `076f04b7549f551848c5ca163b3cc436` + `2023Q0389`, `2024K0295` + `ca65d427dc1d25a1bddcf0d269dd21b0`

### 6. Several sources + DOB

Records from more than one source, with DOB records matched.

Sources: HPD RFP + ZAP 11, NS projected site + ZAP 6, HPD RFP + NS projected site + ZAP 5, planner-added + ZAP 5, EDC + HPD RFP + ZAP 2, EDC + ZAP 2, and one each of EDC + NS projected site + ZAP, EDC + planner-added + ZAP, HPD RFP + NS projected site, HPD RFP + planner-added + ZAP, and NS commitment + ZAP.
The largest is `2020K0316` and `east-new-york` with 286 DOB records.

Examples: `2021M0311` + `2025M0218` + `inwood` + 20 DOB, `2024Q0177` + `9b55a5c29e3a605b62edcc33c64e0185` + 1 DOB, `2023X0327` + `d5e971b0c46ba52548b4c1265c587000` + 1 DOB

## Open questions

The Housing team still needs to say whether each of these is intended.

- Inside an area, should a site record be reduced by the whole area's DOB jobs, or only by the ones on its own site?
- Should a linked project be split back into its sites, or reviewed by hand each round?
- Should records from the same source in one project reduce each other's units? Today they don't, so two ZAP records in one project both count in full (types 3 and 4).
- Should an unmatched DOB record count as a project? The docs say a record that matches nothing becomes a project of one, but the build gives it no `project_id`. Its units are the same either way.
- 41 DOB records are in more than one project, and count once in each (see [KPDB-DOB-01](data_issues.md#kpdb-dob-01)).
- Should Neighborhood Study Rezoning Commitments ever be grouped with other records? One is: `26395b093158a0ab5c2b88bbfe0a5c14`, by a `reassign` row that lists it with `2019K0208`.

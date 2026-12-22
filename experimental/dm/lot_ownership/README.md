# Lot ownership

Exploring whether we can find lots with a common owner that PLUTO's owner names don't show, by linking tax lots to NY State business entities and deeds.
A dbt project over source data in edm-recipes builds the outputs, and a marimo notebook explores what it builds. It has its own venv.

> [!NOTE]
> The outputs cover the whole city. Staten Island deeds aren't in ACRIS, so the deed steps and columns don't cover Staten Island lots.

## How it works

Every tax lot has one owner name, from the city's property tax records (PTS) by way of PLUTO.
One owner often appears under several names.
A landlord can own each building through its own LLC, and the same person can be written `MARTIN, JAMES` on one lot and `MR. & MRS. JAMES MARTIN` on another.
This project links lots that likely have the same owner, using clues beyond the owner name.

**1. Sort each owner.**
Each owner name is sorted as public, missing, a business, a trust, or a person.
Business names are looked up in New York State's business registry.
A name that matches exactly one business gets its DOS ID, the state's ID for it, and its process address, where the business takes legal papers.

**2. Link lots that share a clue.**
Two lots are linked when they share any of these:

| Clue | Example |
|---|---|
| the same registered business | `YBX 4175, LLC` and `YBX 4175 LLC`, which match one DOS ID |
| the same owner name, once spelling is cleaned up | `MARTIN, JAMES` and `MR. & MRS. JAMES MARTIN`, or `PUBLIC STORAGE` and `PUBLIC STORAGE, INC.` |
| the same address for the buyer on each lot's latest deed (not on Staten Island) | `RONGAR REALTY/NEW YORK I` and `RONGER REALTY OF N.Y., INC.`, whose deeds both list 2916 White Plains Rd |
| the same process address in the state registry | `4202 ONEIDA AVENUE, LLC` and `809 CLARENCE AVENUE, LLC`, both at 941 McLean Ave |

**3. Leave out clues that are too common.**
Addresses only match in the same borough, judged by ZIP code, and an address without a ZIP doesn't link anything.
An address doesn't count when more than 10 owners use it, like a law firm or a management company, or when a government agency is one of the buyers there.
For a person, a deed address only counts when another owner there shares a word of their name.
Otherwise people who lived in the same apartment building when they bought would be linked.

**4. Give each lot a summary group.**
Each lot gets one group, A to G: public, no owner name, linked on its tax block through an owner name, linked on its block only through an address, linked only off its block through a name, linked only off its block through an address, or not linked.

**5. Chain lots into link groups.**
Lots are chained through their links into groups, so if A is linked to B and B to C, all three share a `link_group_id`.
Every lot has one, and a lot with no chained links is a group of one.
Only some links chain, since one wrong link merges two whole groups:

- a DOS ID or business name chains anywhere in the city
- a person name or an address only chains on one tax block
- public lots don't chain

So one person's lots on different blocks end up in different groups.
The ID is `group-` and the group's lowest BBL, so it changes when that lot leaves the group or a lower one joins.
Key notes on BBLs, not group IDs.

What it doesn't do:

- **Match names loosely.** Names are compared after cleanup, not by how similar they are, so a typo only links through another clue.
- **Tell people apart.** Person names are matched citywide, so two people with a common name are linked.

How well it works: on White Plains Road, a development site study grouped 63 lots by owner.
All 43 pairs of lots it found had one owner are linked, and none of the 11 pairs judged by name to have different owners are.
Those lots are all neighbors, so links between blocks haven't been checked yet.

The outputs are `lot_owners`, one row per lot with its owner, business match, latest deed, summary group, and link group, and `lot_links`, one row per pair of linked lots with what they share.
To find the lots likely owned with one lot, look up its BBL in `bbl_a` or `bbl_b` of `lot_links`, and filter on `is_same_block` and the `shares_` columns for the clues you trust.
To see a whole likely owner, filter `lot_owners` on its `link_group_id`.

## Sources

The dbt project reads each source from edm-recipes in place, at the versions in `models/_sources.yml`.

| Source | Version | Used for |
|---|---|---|
| `dcp_pluto` | 26v2 | one row per tax lot, with PTS's owner name and PLUTO's owner type |
| `dcp_mappluto_clipped` | 26v2 | lot polygons, clipped to the shoreline. PLUTO's own `geom` is a point |
| `pluto_pts` | 20261109 | not read. Its only owner field is `av_owner`, the name PLUTO already carries, with no owner address |
| `hpd_registrations` ([HPD Multiple Dwelling Registrations](https://data.cityofnewyork.us/d/tesw-yqqr)) | 20261104 | registration to BBL and BIN |
| `hpd_registration_contacts` ([HPD Registration Contacts](https://data.cityofnewyork.us/d/feu5-w2e2)) | 20261104 | the notebook only. Corporate owners, head officers, and agents behind each registration |
| `nysdos_active_corporations` ([NYS Active Corporations](https://data.ny.gov/d/n9v6-gdp6)) | 20261121 | DOS ID, entity name, process address, CEO, and registered agent. Dissolved entities aren't in it |
| `dof_acris_master`, `dof_acris_legals`, and `dof_acris_second_parties` ([ACRIS Real Property Master](https://data.cityofnewyork.us/d/bnx9-e6tj), [Legals](https://data.cityofnewyork.us/d/8h5j-fqxa), and [Parties](https://data.cityofnewyork.us/d/636b-3b5g)) | 20261110 | each lot's latest deeds and who they went to |
| `dof_acris_document_control_codes` ([ACRIS Document Control Codes](https://data.cityofnewyork.us/d/7isb-wh4c)) | 20260805 | not read. What each document type is and what its parties mean, which the `acris_deed_types` var is picked from |

`dof_acris_second_parties` is only party 2 of each document, which is the grantee on a deed.
Deeds come from Master by the `acris_deed_types` var and the borough from Legals, since Master's `recorded_borough` is `1` for most recent documents wherever the lot is.

New York's LLC Transparency Act filings would name the people behind LLCs, but they aren't public.

## Data model

The main things the owner search works with and how they relate. Dotted edges are `is a`.
A Lot here is a row in PLUTO. That's a lot in the [urban planning glossary](../../../docs/glossary-urban-planning.md)'s sense, or a condo's billing lot, which PLUTO uses in place of the condo's base lot.

```mermaid
flowchart LR
  Lot -- is on --> TaxBlock[Tax Block]
  Lot -- is owned by --> Owner
  Lot -- is at --> Address
  Deed -- conveys --> Lot
  Deed -- is granted to --> Owner
  HPDRegistration[HPD Registration] -- registers --> Lot
  HPDRegistration -- lists --> Owner
  Individual -.-> Owner
  BusinessEntity[Business Entity] -.-> Owner
  Trust -.-> Owner
  PublicOwner[Public Owner] -.-> Owner
  Owner -- has --> Address
  BusinessEntity -- has a process --> Address
```

| Entity | Where it comes from |
|---|---|
| Lot | PLUTO, one row per BBL, including condo billing lots |
| Tax Block | the first six digits of a BBL. It isn't always one physical block |
| Owner | PTS names one per lot. A deed can name several |
| Business Entity | NYS Active Corporations, identified by DOS ID |
| Deed | ACRIS Master and Legals |
| HPD Registration | HPD Multiple Dwelling Registrations and Registration Contacts |
| Address | a lot's own address in PLUTO, grantee addresses in ACRIS Parties, and process addresses in NYS Active Corporations |

## Owner search

The dbt project does this for every tax lot in PLUTO.
Each lot follows one path through the tree below, which ends in the groups in [Results](#results).
How lots get linked is in [Links](#links), and the numbered steps after that spell out each part.

```mermaid
flowchart TD
  start[Tax lot in PLUTO] --> public{PLUTO owner type C, M, or O?}
  public -- yes --> g1[A. public ownership]
  public -- no --> named{PTS has an owner name?}
  named -- no, or a placeholder --> g2[B. no owner name]
  named -- yes --> nys{Name matches a NYS entity?}
  nys -- exactly one --> withdos[Entity with a DOS ID]
  nys -- several --> nodos[Entity without a DOS ID]
  nys -- none --> looks{Entity suffix, number, or organization word?}
  looks -- yes --> nodos
  looks -- no --> trust{TRUST in the name?}
  trust -- yes --> trustowner[Trust]
  trust -- no --> person[Individual, with a person key]
  withdos & nodos & trustowner & person --> namelinked{Linked on its tax block through an owner name?}
  namelinked -- yes --> g3[C. linked on its tax block through an owner name]
  namelinked -- no --> addresslinked{Linked on its tax block through an address?}
  addresslinked -- yes --> g4[D. linked on its tax block only through an address]
  addresslinked -- no --> offname{Linked off its tax block through an owner name?}
  offname -- yes --> g5[E. linked only off its tax block, through an owner name]
  offname -- no --> offaddress{Linked off its tax block through an address?}
  offaddress -- yes --> g6[F. linked only off its tax block, only through an address]
  offaddress -- no --> g7[G. not linked to another lot]
```

### Links

Two lots are linked when they share one of these and it counts for both lots.

| Link | Lots that share it | It counts unless |
|---|---|---|
| DOS ID | lots whose owner names matched the same NYS entity | always counts |
| owner name | individuals with the same person key, or entities and trusts without a DOS ID with the same name once entity suffixes are dropped | always counts |
| grantee address (not Staten Island) | lots whose latest deeds went to someone at the same address | a government is a grantee there, more than 10 lot owners use it, or the lot is owned by an individual whose name shares no word with another owner there |
| NYS process address | lots whose entity uses it, and entity-owned lots at that address | more than 10 lot owners use it |

The individual rule leaves out buyers who lived at an address, often an apartment building, owned or rented by someone unrelated.
It keeps family members and the same person written two ways, like `MONTES, MANUEL` and `MANUEL J MONTES`.
Name words leave out words many unrelated owners share, like `LLC`, `REALTY`, or `BRONX`.
It also drops some real links, like `YONGCHANG REALTY LLC` and `LIN, YONG ZHEN`, since `YONGCHANG` and `YONG` aren't the same word.

### Classify the owner

1. If PLUTO's owner type is C, M, or O (from COLP), flag the lot `has_public_ownership` and stop.
   Owner type X only means fully tax exempt, which includes private institutions, so those lots go on with `is_fully_tax_exempt` set.
2. If PTS has no owner name, or a placeholder (`UNAVAILABLE OWNER`, `NAME NOT ON FILE`, `UNKNOWN`), flag the lot `has_no_owner_name` and stop.
   Most condo billing lots end here.
3. Normalize the PTS owner name: uppercase, drop punctuation, and spell entity suffixes one way (`L.L.C.` and `LIMITED LIABILITY COMPANY` become `LLC`).
   Names are compared with spaces removed, since PTS splits some long names with a stray space (`CORPORATI ON`).
4. Look the name up in NYS Active Corporations, and keep the DOS ID only if exactly one entity has that name.
   If no entity does, and the name has no comma and has a number or a business word like `REALTY` or `HOLDINGS`, look it up again without entity suffixes, so `245 PD REALTY` finds `245 PD REALTY LLC`.
5. Flag the owner as one of:
   - `is_owned_by_an_entity` if the name ends in an entity suffix, matched one or more NYS entities, or has no comma and has a number or an organization word (the business words, plus words like `UNIVERSITY`, `CHURCH`, or `HDFC`)
   - `is_owned_by_a_trust` if the name has `TRUST` in it
   - `is_owned_by_an_individual` otherwise
6. For an individual, make a person key by turning `LAST, FIRST` into `FIRST LAST`, since PTS writes names both ways.
   Titles and generational suffixes are dropped, so `MR. & MRS. JAMES MARTIN` and `MARTIN, JAMES JR` both become `JAMES MARTIN`.

### Check the latest deed

7. Find the lot's latest deeds in ACRIS and check whether the PTS owner is one of the grantees.
   A deed is a document type in the `acris_deed_types` var: deeds and other conveyances, not mortgages, leases, or contracts.
   Its date is the document date, or the recorded date when there's none.
   Every deed dated on the latest date counts, since one sale can be recorded as several deeds.

### Link lots

8. Link lots that share any of:
   - a DOS ID
   - a normalized owner name: the person key for individuals, or the name without its entity suffix for entities and trusts without a DOS ID
   - a grantee address on their latest deeds
   - a NYS process address, either the owning entity's process address or the lot's own address when an entity owns the lot

   Addresses match on the house number and street, and on the borough from the ZIP code, since one street address can be in several boroughs. Outside the city they match on the ZIP's first three digits. The rest of a ZIP is often mistyped or out of date.
9. Count each lot's linked lots, citywide and on its own tax block, using only links that count (see [Links](#links)).
   Only lot owners count toward the limit of 10 per address, so a building full of law offices that own no lots doesn't hide one owner's office in it.

10. Chain lots into link groups through pairs that share a DOS ID or business name, or a person name or address on the same tax block, leaving out public lots.
HPD head officers are measured but not used as a link, since they include co-op board members and property managers.

## Results

From `dim_lot`'s `lot_group` and `dim_lot_pair`, with the source versions above.
Every lot is in exactly one group, checked top to bottom.
A link through an owner name is one PLUTO's names nearly show already: the same name up to spelling, punctuation, and entity suffixes. A link through an address is one they don't.

| Group | Lots | % |
|---|---|---|
| A. public ownership | 14,488 | 1.7 |
| B. no owner name | 9,236 | 1.1 |
| C. linked on its tax block through an owner name | 66,794 | 7.8 |
| D. linked on its tax block only through an address | 14,592 | 1.7 |
| E. linked only off its tax block, through an owner name | 128,240 | 14.9 |
| F. linked only off its tax block, only through an address | 68,599 | 8.0 |
| G. not linked to another lot | 556,335 | 64.8 |
| total | 858,284 | 100.0 |

By borough. Staten Island has few address links, since its deeds aren't in ACRIS.

| Borough | Lots | % not linked (G) | % linked only through an address (D, F) |
|---|---|---|---|
| Manhattan | 42,504 | 46.2 | 23.3 |
| Bronx | 89,362 | 60.0 | 11.6 |
| Brooklyn | 276,106 | 63.2 | 12.3 |
| Queens | 324,483 | 67.1 | 8.2 |
| Staten Island | 125,829 | 72.1 | 1.8 |

The same lots by kind of link. These overlap, since a lot can have several kinds.

| Link | Lots linked | % of lots | Lots linked on their tax block | % |
|---|---|---|---|---|
| `pts_person_name` | 137,864 | 16.1 | 28,257 | 3.3 |
| `latest_deed_grantee_address` | 119,955 | 14.0 | 43,070 | 5.0 |
| `nys_process_address` | 73,993 | 8.6 | 27,941 | 3.3 |
| `dos_id` | 41,290 | 4.8 | 29,690 | 3.5 |
| `pts_entity_name` | 17,812 | 2.1 | 9,119 | 1.1 |

Groups E and F are the least reliable.
Person names are linked citywide, so group E includes different people with common names.
The links between two entities still in it look mostly real, like `4202 ONEIDA AVENUE, LLC` and `809 CLARENCE AVENUE, LLC`, which share a grantee and a process address.
The White Plains Road owner groups check links between neighbors (see [Labels](#labels)). How often a link across blocks means the same owner hasn't been measured.

Link groups: 37,417 groups have more than one lot, and they hold 101,045 lots.
The largest has 357 lots, the `TOWNHOUSE RENTAL` LLCs.
Every White Plains Road owner group is in one link group.
Some agencies, like NYC Transit and NYS DOT, aren't public in PLUTO's owner type, so they chain. A few private lots join them through a deed address on the same block.

## Models

A small dbt project on DuckDB (dbt v2), like `experimental/dm/analysis`.
It reads each source from edm-recipes in place, at the versions in `models/_sources.yml`.
Normalized names and addresses end in `_key`, and the normalizing is in `macros/normalize.sql`.

| Model | Grain |
|---|---|
| `dim_lot` | tax lot (`bbl`) in PLUTO, citywide, with its owner, NYS entity, latest deed, links, summary group, and link group |
| `dim_lot_pair` | pair of lots that share at least one counted link (`bbl_a`, `bbl_b`), with what they share |
| `lot_owners` | `dim_lot` for the boroughs in the `output_boroughs` var |
| `lot_links` | `dim_lot_pair` for pairs with a lot in those boroughs |

Column docs are in `models/_docs.md`.
The intermediate models are grouped by source (`nys/`, `acris/`) and by grain (`lots/`, `links/`).
`int_lot_links` is the one row per lot and thing it shares, with `is_counted`, and `int_lot_pairs` joins it to itself.

Lots and pairs are built citywide, since owner names and NYS entities cover the city.
ACRIS is read for the boroughs in the `acris_boroughs` var, which leaves out Staten Island.

## Labels

`labels/link_sample.csv` is a fixed sample of 100 pairs of lots that share a link, for measuring how often each kind of link means the same owner.
Labeling is on hold for now.
The notebook writes the file once and never overwrites it.
Fill in `is_same_owner` with `yes`, `no`, or `unsure`, and the notebook scores each kind of link.

`labels/white_plains_road_owner_groups.csv` has 63 lots along White Plains Road in the Bronx, grouped by owner.
They come from a development site study, where `merger_id` is a site made by merging adjacent lots.
A site isn't always one owner, so `owner_group` is the owner, and `basis` says how it was decided:

| `basis` | Meaning |
|---|---|
| `same name` | PTS names match once normalized |
| `similar name` | PTS names differ in punctuation, spacing, a suffix, or a cut-off ending |
| `sheet note` | the study's author noted the lots have the same owner |
| `different name` | in a site with another owner, judged from PTS names only |
| `unknown` | not grouped |

`sheet_owner_name` and `sheet_note` are copied from the study. The owner names there are mostly PTS's.
Only lots in the same site or owner group are labeled, so a pair that's in neither says nothing.
The links join all 43 pairs of lots in the same owner group, and none of the 11 pairs in the same site with different owner groups.

## Running it

From this folder, with direnv loading the repo's root `.env` for S3 credentials and setting `DBT_PROFILES_DIR`:

```bash
uv venv --python 3.13
uv pip install --python .venv/bin/python --requirement requirements.txt

dbt build
python scripts/export.py
```

`scripts/export.py` writes these to `data/exports/`:

| File | What's in it |
|---|---|
| `lot_ownership_bk.gpkg`, and one for each other borough | two layers: `lot_owners`, with the borough's lot polygons, and `lot_links`, with a line between each pair of linked lots that has a lot in the borough |
| `lot_owners.parquet`, `lot_links.parquet` | the same two tables as GeoParquet |
| `lot_owners_bk.pmtiles`, and one for each other borough | vector tiles of the borough's lot polygons, for web maps like GeoLibre. Lots without a polygon are left out |
| `lot_owners.csv` | `lot_owners`, without geometry |
| `lot_links.csv` | `lot_links`, without geometry, which joins to lots on `bbl_a` and `bbl_b` |

The tests include the White Plains Road owner groups: a pair of lots with one owner that isn't linked fails the build, and a linked pair with different owners is a warning.

To explore, `marimo edit notebooks/explore_ownership.py`. It reads `data/lot_ownership.duckdb`, so build first, and close it before building again: DuckDB allows one writer.

To change dependencies, edit `requirements.in` and run `uv pip compile requirements.in -o requirements.txt --python-version 3.13`.

### Opening PMTiles in GeoLibre

GeoLibre opens PMTiles by URL, not from a local file.
To open the exported ones, serve their folder on localhost:

```bash
python scripts/serve_tiles.py data/exports
```

Then in GeoLibre, go to Add data, Cloud formats, PMTiles Layer, and enter a URL like `http://127.0.0.1:8765/lot_owners_bk.pmtiles`.
The tiles' layer is `lot_owners`.
The server only runs while that terminal is open.
It uses its own script because PMTiles readers ask for parts of the file, which `python -m http.server` can't serve.

import marimo

__generated_with = "0.25.2"
app = marimo.App(width="full")


@app.cell
def _():
    import os
    from pathlib import Path

    import duckdb
    import marimo as mo

    PROJECT_DIR = Path(__file__).parent.parent
    # built by `dbt build`. Close the notebook before building, since DuckDB allows one writer.
    DATABASE = PROJECT_DIR / "data" / "lot_ownership.duckdb"
    LINK_SAMPLE = PROJECT_DIR / "labels" / "link_sample.csv"
    OWNER_GROUPS = PROJECT_DIR / "labels" / "white_plains_road_owner_groups.csv"
    # read only here, for exploring HPD contacts
    HPD_CONTACTS = "s3://edm-recipes/datasets/hpd_registration_contacts/20261104/hpd_registration_contacts.parquet"
    return DATABASE, HPD_CONTACTS, LINK_SAMPLE, OWNER_GROUPS, duckdb, mo, os


@app.cell(hide_code=True)
def _(mo):
    mo.md("""
    # Lot ownership: feasibility

    Can we link a lot's owner name from PTS to a NYS DOS entity, and group lots by owner beyond what identical
    PTS names already show? This explores what the dbt project builds, so run `dbt build` first. ACRIS covers
    every borough but Staten Island. The summaries below are for the Bronx.
    """)
    return


@app.cell
def _(DATABASE, HPD_CONTACTS, duckdb, os):
    con = duckdb.connect(str(DATABASE), read_only=True)
    con.sql("LOAD spatial")
    # the same S3 credentials dcpy uses, from the repo's root .env
    con.execute(
        "CREATE SECRET edm_recipes (TYPE s3, KEY_ID ?, SECRET ?, ENDPOINT ?, REGION 'us-east-1')",
        [
            os.environ["AWS_ACCESS_KEY_ID"],
            os.environ["AWS_SECRET_ACCESS_KEY"],
            os.environ["AWS_S3_ENDPOINT"].removeprefix("https://"),
        ],
    )
    con.sql(
        f"""
        -- dim_lot, with the normalized owner keys and units the cells below use
        CREATE TEMP VIEW lot AS
        SELECT dim_lot.* EXCLUDE (geom), o.ownername, o.owner_key, o.owner_person_key, o.owner_match_key,
               o.owner_bare_key, o.unitsres
        FROM dim_lot JOIN int_lot_owners AS o USING (bbl);

        CREATE TEMP VIEW hpd_contact AS
        SELECT
            registrationid AS registration_id,
            type AS contact_type,
            contactdescription AS contact_description,
            corporationname AS corporation_name,
            -- uppercased only, since the name macros are dbt's
            upper(concat_ws(' ', firstname, lastname)) AS person_key
        FROM '{HPD_CONTACTS}';
        """
    )

    def q(sql: str):
        return con.sql(sql).df()

    return (q,)


@app.cell(hide_code=True)
def _(mo):
    mo.md("""
    ## Owner kinds

    Each lot gets one of these flags, so a null `dos_id` reads as "owned by a person", not "match failed".
    An entity is a name with an entity suffix or one that exactly matches a NYS entity name.
    """)
    return


@app.cell
def _(q):
    q(
        """
        SELECT
            has_public_ownership, is_owned_by_an_entity, is_owned_by_a_trust, is_owned_by_an_individual, has_no_owner_name,
            count(*) AS lots,
            round(100 * count(*) / sum(count(*)) OVER (), 1) AS pct
        FROM lot
        GROUP BY ALL
        ORDER BY lots DESC
        """
    )
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md("""
    ## PTS owner name to NYS entity

    Exact match on the normalized name. A name matching more than one DOS ID is left unmatched.
    """)
    return


@app.cell
def _(q):
    q(
        """
        SELECT
            count(*) AS entity_lots,
            count(*) FILTER (WHERE has_one_nys_entity) AS one_dos_id,
            count(*) FILTER (WHERE has_several_nys_entities) AS several_dos_ids,
            round(100 * count(*) FILTER (WHERE has_one_nys_entity) / count(*), 1) AS pct_one_dos_id
        FROM lot
        WHERE is_owned_by_an_entity
        """
    )
    return


@app.cell
def _(q):
    q(
        """
        -- most common unmatched entity owners, to see why they miss (split words, out-of-state, dissolved)
        SELECT owner_key, count(*) AS lots
        FROM lot
        WHERE is_owned_by_an_entity AND NOT has_one_nys_entity
        GROUP BY ALL
        ORDER BY lots DESC
        LIMIT 50
        """
    )
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md("""
    ## Shared process addresses

    How many NYS entities share the process address of a lot-owning entity. Registered agent services and law
    firms make this a weak link on its own, so it's kept as a count to filter on, not used to group.
    """)
    return


@app.cell
def _(q):
    q(
        """
        SELECT
            CASE
                WHEN process_address_nys_entities = 1 THEN '1'
                WHEN process_address_nys_entities <= 3 THEN '2-3'
                WHEN process_address_nys_entities <= 10 THEN '4-10'
                WHEN process_address_nys_entities <= 100 THEN '11-100'
                ELSE 'over 100'
            END AS nys_entities_at_process_address,
            count(DISTINCT dos_id) AS lot_owning_entities,
            count(*) AS lots
        FROM lot
        WHERE dos_id IS NOT NULL AND process_address_nys_entities IS NOT NULL
        GROUP BY ALL
        ORDER BY min(process_address_nys_entities)
        """
    )
    return


@app.cell
def _(q):
    q(
        """
        SELECT n.process_address_key, a.nys_entities, count(DISTINCT lot.dos_id) AS lot_owning_entities,
               count(*) AS lots, count(DISTINCT lot.borough_block) AS blocks
        FROM lot
        JOIN int_nys_entities AS n USING (dos_id)
        JOIN int_nys_process_addresses AS a USING (process_address_key)
        GROUP BY ALL
        ORDER BY a.nys_entities DESC
        LIMIT 20
        """
    )
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md("""
    ## HPD registration coverage

    HPD registers multiple dwellings, so this covers residential buildings with three or more units, not
    everything.
    """)
    return


@app.cell
def _(q):
    q(
        """
        SELECT
            unitsres >= 3 AS has_three_plus_units,
            count(*) AS lots,
            count(*) FILTER (WHERE has_hpd_registration) AS lots_registered,
            round(100 * count(*) FILTER (WHERE has_hpd_registration) / count(*), 1) AS pct_registered
        FROM lot
        GROUP BY ALL
        ORDER BY ALL
        """
    )
    return


@app.cell
def _(q):
    q(
        """
        -- the head officers spanning the most PTS owner names, to eyeball whether they're owners or managers
        WITH head_officer AS (
            SELECT DISTINCT r.bbl, c.person_key
            FROM stg_hpd_registrations AS r JOIN hpd_contact AS c USING (registration_id)
            WHERE c.contact_type = 'HeadOfficer' AND c.person_key IS NOT NULL
        )
        SELECT person_key, count(DISTINCT bbl) AS lots, count(DISTINCT owner_key) AS pts_owner_names,
               count(DISTINCT borough_block) AS blocks, list(DISTINCT owner_key)[:5] AS example_owner_names
        FROM head_officer JOIN lot USING (bbl)
        GROUP BY ALL
        ORDER BY pts_owner_names DESC
        LIMIT 30
        """
    )
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md("""
    ## ACRIS: PTS owner vs latest deed (Bronx)

    `is_pts_owner_a_latest_grantee` is false where PTS names someone the latest deed didn't go to, and null where
    there's no deed to compare (condo units, lots with no deed of the types in the `acris_deed_types` var).
    """)
    return


@app.cell
def _(q):
    q(
        """
        SELECT
            is_owned_by_an_entity, is_owned_by_a_trust, is_owned_by_an_individual,
            is_pts_owner_a_latest_grantee,
            count(*) AS lots,
            round(100 * count(*) / sum(count(*)) OVER (PARTITION BY is_owned_by_an_entity, is_owned_by_a_trust, is_owned_by_an_individual), 1) AS pct_of_kind,
            round(avg(latest_deed_grantees), 2) AS avg_grantees
        FROM lot
        WHERE has_acris_coverage AND NOT has_public_ownership AND NOT has_no_owner_name
        GROUP BY 1, 2, 3, 4
        ORDER BY ALL
        """
    )
    return


@app.cell
def _(q):
    q(
        """
        -- the example block
        SELECT lot.bbl, lot.ownername AS pts_owner, lot.latest_deed_date, lot.is_pts_owner_a_latest_grantee,
               list(DISTINCT g.name ORDER BY g.name) AS grantees,
               list(DISTINCT g.address ORDER BY g.address) AS grantee_addresses
        FROM lot LEFT JOIN int_acris_latest_deed_grantees AS g USING (bbl)
        WHERE lot.borough_block = '205109'
        GROUP BY ALL
        ORDER BY lot.bbl
        """
    )
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md("""
    ## Links between lots

    Each row says two or more lots share something: a DOS ID, a person's name, or a grantee address on their
    latest deeds. Whether the lots are on one block is a column, not a filter, since common ownership can cross
    blocks and two neighbors can share a name by chance.
    """)
    return


@app.cell
def _(q):
    q(
        """
        WITH link_group AS (
            SELECT link_type, link_key, count(DISTINCT bbl) AS lots, count(DISTINCT borough_block) AS blocks
            FROM int_lot_links
            GROUP BY ALL
            HAVING count(DISTINCT bbl) > 1
        )
        SELECT
            link_type,
            blocks = 1 AS is_one_block,
            count(*) AS groups,
            sum(lots) AS lots,
            max(lots) AS largest_group
        FROM link_group
        GROUP BY ALL
        ORDER BY ALL
        """
    )
    return


@app.cell
def _(q):
    q(
        """
        -- grantee addresses shared by the most lots: owners' offices, or a lender's or lawyer's address
        SELECT link_key AS grantee_address, count(DISTINCT bbl) AS lots, count(DISTINCT borough_block) AS blocks,
               list(DISTINCT lot.ownername)[:5] AS example_pts_owners
        FROM int_lot_links JOIN lot USING (bbl, borough_block)
        WHERE link_type = 'latest_deed_grantee_address'
        GROUP BY ALL
        ORDER BY lots DESC
        LIMIT 30
        """
    )
    return


@app.cell
def _(q):
    q(
        """
        -- the Zottola lots, found through the grantee address on lots 1 and 4
        SELECT lot.bbl, lot.borough_block, lot.address, lot.ownername, lot.dos_id, l.link_type
        FROM int_lot_links AS l JOIN lot USING (bbl, borough_block)
        WHERE (l.link_type = 'latest_deed_grantee_address' AND l.link_key = '2005 HOBART AVE')
           OR l.link_key IN (SELECT dos_id FROM int_nys_entities WHERE process_address_key = '2005 HOBART AVE')
        ORDER BY lot.bbl
        """
    )
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md("""
    ## Summary (Bronx)

    Every Bronx lot in exactly one group, checked top to bottom, so the groups add up to all Bronx lots.
    A link through an owner name means a DOS ID or the same normalized owner name, which PLUTO already shows.
    A link through an address means a grantee or NYS process address, which PLUTO doesn't.
    """)
    return


@app.cell
def _(q):
    q(
        """
        WITH grouped AS (SELECT lot_group FROM lot WHERE borough = 'BX')
        SELECT lot_group, count(*) AS lots, round(100 * count(*) / sum(count(*)) OVER (), 1) AS pct
        FROM grouped
        GROUP BY ALL
        UNION ALL
        SELECT 'total', count(*), 100.0 FROM grouped
        ORDER BY lot_group
        """
    )
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md("""
    The same lots by kind of link. These overlap: a lot can have several kinds of link.
    """)
    return


@app.cell
def _(q):
    q(
        """
        WITH bx AS (SELECT bbl, borough_block FROM lot WHERE borough = 'BX'),
        lot_link_type AS (
            SELECT a.bbl, a.link_type, bool_or(a.borough_block = b.borough_block) AS is_on_block
            FROM int_lot_links AS a JOIN int_lot_links AS b USING (link_type, link_key)
            WHERE a.is_counted AND b.is_counted AND a.bbl <> b.bbl AND a.bbl IN (SELECT bbl FROM bx)
            GROUP BY ALL
        )
        SELECT
            link_type,
            count(*) AS lots_linked,
            round(100 * count(*) / (SELECT count(*) FROM bx), 1) AS pct_of_bronx_lots,
            count(*) FILTER (WHERE is_on_block) AS lots_linked_on_block,
            round(100 * count(*) FILTER (WHERE is_on_block) / (SELECT count(*) FROM bx), 1) AS pct_on_block
        FROM lot_link_type
        GROUP BY ALL
        ORDER BY lots_linked DESC
        """
    )
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md("""
    ## Labeling links

    A fixed sample of 100 pairs of lots that share a link, to measure how often a link means the same owner.
    It's written to `labels/link_sample.csv` once and never overwritten. Fill in `is_same_owner` with `yes`, `no`,
    or `unsure`, and the next cell scores it.

    | Kind of link | Pairs | Why |
    |---|---|---|
    | grantee address, different owner names | 40 | the link most likely to add owners PLUTO doesn't show |
    | NYS process address, different DOS IDs, 10 or fewer entities there | 20 | not used yet. It's what connects the PLAX LLCs |
    | person name, different blocks | 20 | the "JOHN SMITH" problem |
    | person name, same block | 20 | |
    """)
    return


@app.cell
def _(LINK_SAMPLE, q):
    _sample = q(
        """
        WITH address_pair AS (
            SELECT 'grantee address' AS kind, a.bbl AS bbl_a, b.bbl AS bbl_b, a.link_key AS shared
            FROM int_lot_links AS a JOIN int_lot_links AS b USING (link_type, link_key)
            JOIN lot AS la ON la.bbl = a.bbl JOIN lot AS lb ON lb.bbl = b.bbl
            WHERE a.link_type = 'latest_deed_grantee_address' AND a.is_counted AND b.is_counted AND a.bbl < b.bbl
              AND coalesce(la.owner_person_key, '') <> coalesce(lb.owner_person_key, '')
              AND la.owner_match_key <> lb.owner_match_key
            ORDER BY hash(a.bbl || b.bbl) LIMIT 40
        ),
        process_pair AS (
            SELECT 'process address' AS kind, la.bbl AS bbl_a, lb.bbl AS bbl_b, ea.process_address_key AS shared
            FROM lot AS la JOIN int_nys_entities AS ea ON ea.dos_id = la.dos_id
            JOIN int_nys_entities AS eb ON eb.process_address_key = ea.process_address_key AND eb.dos_id > ea.dos_id
            JOIN lot AS lb ON lb.dos_id = eb.dos_id
            WHERE la.process_address_nys_entities <= 10
            QUALIFY row_number() OVER (PARTITION BY ea.process_address_key ORDER BY hash(la.bbl || lb.bbl)) = 1
            ORDER BY hash(la.bbl || lb.bbl) LIMIT 20
        ),
        person_pair AS (
            SELECT a.borough_block = b.borough_block AS is_same_block, a.bbl AS bbl_a, b.bbl AS bbl_b, a.link_key AS shared
            FROM int_lot_links AS a JOIN int_lot_links AS b USING (link_type, link_key)
            WHERE a.link_type = 'pts_person_name' AND a.bbl < b.bbl
            -- one pair per name, so a few common names don't fill the sample
            QUALIFY row_number() OVER (PARTITION BY a.link_key, a.borough_block = b.borough_block ORDER BY hash(a.bbl || b.bbl)) = 1
        ),
        pair AS (
            SELECT * FROM address_pair
            UNION ALL SELECT * FROM process_pair
            UNION ALL (SELECT 'person name, different blocks', bbl_a, bbl_b, shared FROM person_pair
                       WHERE NOT is_same_block ORDER BY hash(bbl_a || bbl_b) LIMIT 20)
            UNION ALL (SELECT 'person name, same block', bbl_a, bbl_b, shared FROM person_pair
                       WHERE is_same_block ORDER BY hash(bbl_a || bbl_b) LIMIT 20)
        )
        SELECT
            pair.kind, pair.shared, pair.bbl_a, pair.bbl_b,
            la.ownername AS owner_a, lb.ownername AS owner_b,
            la.address AS address_a, lb.address AS address_b,
            la.borough_block = lb.borough_block AS is_same_block,
            NULL AS is_same_owner, NULL AS note
        FROM pair JOIN lot AS la ON la.bbl = pair.bbl_a JOIN lot AS lb ON lb.bbl = pair.bbl_b
        ORDER BY pair.kind, pair.bbl_a
        """
    )
    if not LINK_SAMPLE.exists():
        LINK_SAMPLE.parent.mkdir(exist_ok=True)
        _sample.to_csv(LINK_SAMPLE, index=False)
    # the saved sample, which differs from a fresh one once the links change
    q(f"SELECT * FROM read_csv('{LINK_SAMPLE}', all_varchar = true)")
    return


@app.cell
def _(LINK_SAMPLE, mo, q):
    mo.stop(not LINK_SAMPLE.exists())
    q(
        f"""
        SELECT
            kind,
            count(*) AS pairs,
            count(*) FILTER (WHERE is_same_owner = 'yes') AS yes,
            count(*) FILTER (WHERE is_same_owner = 'no') AS no,
            count(*) FILTER (WHERE is_same_owner = 'unsure') AS unsure,
            count(*) FILTER (WHERE is_same_owner IS NULL) AS unlabeled,
            round(100 * count(*) FILTER (WHERE is_same_owner = 'yes')
                / nullif(count(*) FILTER (WHERE is_same_owner IN ('yes', 'no')), 0), 1) AS pct_same_owner
        FROM read_csv('{LINK_SAMPLE}', all_varchar = true)
        GROUP BY kind
        ORDER BY kind
        """
    )
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md("""
    ## Known owner groups

    Lots along White Plains Road grouped by owner, from a development site study (see the README's Labels).
    Pairs come from lots in the same owner group or the same site, which share a counted link if the
    notebook links them. A different owner group pair that's linked may be a false link.
    """)
    return


@app.cell
def _(OWNER_GROUPS, q):
    q(
        f"""
        CREATE OR REPLACE TEMP TABLE owner_group_pair AS
        WITH known AS (
            SELECT * FROM read_csv('{OWNER_GROUPS}', all_varchar = true) WHERE owner_group IS NOT NULL
        ),
        pair AS (
            SELECT a.bbl AS bbl_a, b.bbl AS bbl_b, a.owner_group AS group_a, b.owner_group AS group_b,
                   a.owner_group = b.owner_group AS is_same_owner_group
            FROM known AS a JOIN known AS b
                ON a.bbl < b.bbl AND (a.owner_group = b.owner_group OR a.merger_id = b.merger_id)
        ),
        shared AS (
            SELECT a.bbl AS bbl_a, b.bbl AS bbl_b, list(DISTINCT a.link_type ORDER BY a.link_type) AS link_types
            FROM int_lot_links AS a JOIN int_lot_links AS b USING (link_type, link_key)
            WHERE a.bbl < b.bbl AND a.is_counted AND b.is_counted
            GROUP BY ALL
        )
        SELECT pair.*, shared.link_types, shared.link_types IS NOT NULL AS is_linked
        FROM pair LEFT JOIN shared USING (bbl_a, bbl_b)
        """
    )
    q(
        """
        SELECT
            CASE WHEN is_same_owner_group THEN 'same owner group' ELSE 'different owner group' END AS pair,
            count(*) AS pairs,
            count(*) FILTER (WHERE is_linked) AS linked,
            round(100 * count(*) FILTER (WHERE is_linked) / count(*), 1) AS pct_linked
        FROM owner_group_pair
        GROUP BY ALL
        ORDER BY pair DESC
        """
    )
    return


@app.cell
def _(q):
    q(
        """
        -- the misses and false links, with the links each pair shares
        SELECT p.*, la.ownername AS owner_a, lb.ownername AS owner_b
        FROM owner_group_pair AS p JOIN lot AS la ON la.bbl = p.bbl_a JOIN lot AS lb ON lb.bbl = p.bbl_b
        WHERE is_same_owner_group <> is_linked
        ORDER BY group_a, bbl_a, bbl_b
        """
    )
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md("""
    ## Draft output

    One row per lot. Nulls in `dos_id`, `person_key`, and the deed columns are explained by the flags.
    """)
    return


@app.cell
def _(q):
    q(
        """
        SELECT
            bbl, borough_block, ownername AS owner_name,
            has_public_ownership, is_owned_by_an_entity, is_owned_by_a_trust, is_owned_by_an_individual, has_no_owner_name,
            is_fully_tax_exempt, is_condo_billing_lot,
            CASE WHEN is_owned_by_an_individual THEN owner_person_key END AS person_key,
            nys_entity_name, dos_id, process_address_nys_entities,
            has_hpd_registration, has_acris_coverage, latest_deed_date, latest_deed_grantees, is_pts_owner_a_latest_grantee,
            linked_lots, linked_lots_on_block
        FROM lot
        WHERE borough_block IN ('204231', '205109')
        ORDER BY bbl
        """
    )
    return


if __name__ == "__main__":
    app.run()

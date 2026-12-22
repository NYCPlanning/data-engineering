{{ config(materialized='table') }}

-- one row per lot, with the group of lots it's chained to through pairs that likely share an owner.
-- Person names and addresses only chain on one tax block, since chaining them citywide joins different people
-- with a common name. Public lots don't chain, since agencies share addresses with unrelated owners.
WITH RECURSIVE chaining_pair AS (
    SELECT pair.bbl_a, pair.bbl_b
    FROM {{ ref('int_lot_pairs') }} AS pair
    INNER JOIN {{ ref('int_lot_owners') }} AS lot_a ON pair.bbl_a = lot_a.bbl
    INNER JOIN {{ ref('int_lot_owners') }} AS lot_b ON pair.bbl_b = lot_b.bbl
    WHERE
        NOT lot_a.has_public_ownership
        AND NOT lot_b.has_public_ownership
        AND (
            pair.shares_dos_id
            OR pair.shares_entity_name
            OR (pair.is_same_block AND (pair.shares_person_name OR pair.shares_grantee_address OR pair.shares_process_address))
        )
),

edge AS (
    SELECT bbl_a AS bbl, bbl_b AS neighbor FROM chaining_pair
    UNION ALL
    SELECT bbl_b AS bbl, bbl_a AS neighbor FROM chaining_pair
),

-- each lot takes the lowest BBL among its neighbors' labels until nothing changes. USING KEY keeps one row per lot,
-- and each step only passes on labels that changed in the step before.
component (bbl, root) USING KEY (bbl) AS (
    SELECT DISTINCT bbl, bbl AS root FROM edge
    UNION
    SELECT edge.neighbor AS bbl, min(component.root) AS root
    FROM component
    INNER JOIN edge ON component.bbl = edge.bbl
    INNER JOIN recurring.component AS current ON edge.neighbor = current.bbl
    GROUP BY edge.neighbor, current.root
    HAVING min(component.root) < current.root
),

lot_root AS (
    SELECT
        lot.bbl,
        lot.ownername,
        coalesce(component.root, lot.bbl) AS root
    FROM {{ ref('int_lot_owners') }} AS lot
    LEFT JOIN component USING (bbl)
),

group_name AS (
    SELECT
        root,
        arg_min(ownername, (-name_lots, first_bbl)) AS link_group_name
    FROM (
        SELECT root, ownername, count(*) AS name_lots, min(bbl) AS first_bbl
        FROM lot_root
        WHERE ownername IS NOT NULL
        GROUP BY root, ownername
    )
    GROUP BY root
)

SELECT
    lot_root.bbl,
    'group-' || lot_root.root::varchar AS link_group_id,
    group_name.link_group_name,
    count(*) OVER (PARTITION BY lot_root.root) AS link_group_lots
FROM lot_root
LEFT JOIN group_name USING (root)

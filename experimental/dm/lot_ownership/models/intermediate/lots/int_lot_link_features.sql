{{ config(materialized='table') }}

-- how many other lots each lot is linked to, anywhere and on its own tax block, whether through an owner name
-- (a DOS ID or the same normalized name) or an address, and the summary group that follows
WITH directed AS (
    SELECT
        bbl_a AS bbl,
        is_same_block,
        shares_dos_id OR shares_entity_name OR shares_person_name AS is_by_owner_name,
        shares_grantee_address OR shares_process_address AS is_by_address
    FROM {{ ref('int_lot_pairs') }}
    UNION ALL
    SELECT
        bbl_b,
        is_same_block,
        shares_dos_id OR shares_entity_name OR shares_person_name,
        shares_grantee_address OR shares_process_address
    FROM {{ ref('int_lot_pairs') }}
),

metrics AS (
    SELECT
        bbl,
        count(*) AS linked_lots,
        count(*) FILTER (WHERE is_same_block) AS linked_lots_on_block,
        bool_or(is_by_owner_name) AS is_linked_by_owner_name,
        bool_or(is_by_owner_name AND is_same_block) AS is_linked_by_owner_name_on_block,
        bool_or(is_by_address) AS is_linked_by_address,
        bool_or(is_by_address AND is_same_block) AS is_linked_by_address_on_block
    FROM directed
    GROUP BY bbl
),

lot AS (
    SELECT
        owner.bbl,
        owner.has_public_ownership,
        owner.has_no_owner_name,
        coalesce(metrics.linked_lots, 0) AS linked_lots,
        coalesce(metrics.linked_lots_on_block, 0) AS linked_lots_on_block,
        coalesce(metrics.is_linked_by_owner_name, false) AS is_linked_by_owner_name,
        coalesce(metrics.is_linked_by_owner_name_on_block, false) AS is_linked_by_owner_name_on_block,
        coalesce(metrics.is_linked_by_address, false) AS is_linked_by_address,
        coalesce(metrics.is_linked_by_address_on_block, false) AS is_linked_by_address_on_block
    FROM {{ ref('int_lot_owners') }} AS owner
    LEFT JOIN metrics USING (bbl)
)

SELECT
    * EXCLUDE (has_public_ownership, has_no_owner_name),
    -- checked top to bottom, so every lot is in exactly one group
    CASE
        WHEN has_public_ownership THEN 'A. public ownership'
        WHEN has_no_owner_name THEN 'B. no owner name'
        WHEN is_linked_by_owner_name_on_block THEN 'C. linked on its tax block through an owner name'
        WHEN is_linked_by_address_on_block THEN 'D. linked on its tax block only through an address'
        WHEN is_linked_by_owner_name THEN 'E. linked only off its tax block, through an owner name'
        WHEN is_linked_by_address THEN 'F. linked only off its tax block, only through an address'
        ELSE 'G. not linked to another lot'
    END AS lot_group
FROM lot

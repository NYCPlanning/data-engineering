{{ config(materialized='table') }}

-- one row per lot and thing it shares with other lots. is_counted leaves out addresses that are a government's
-- or that many lot owners share, which link unrelated owners.
SELECT
    bbl,
    borough_block,
    'dos_id' AS link_type,
    dos_id AS link_key,
    NULL::INTEGER AS address_owner_names,
    NULL::INTEGER AS address_nys_entities,
    true AS is_counted
FROM {{ ref('int_lot_owners') }}
WHERE dos_id IS NOT NULL

UNION ALL

SELECT bbl, borough_block, 'pts_person_name', owner_person_key, NULL, NULL, true
FROM {{ ref('int_lot_owners') }}
WHERE is_owned_by_an_individual

UNION ALL

-- without the entity suffix, so "X", "X INC", and "X LLC" link
SELECT bbl, borough_block, 'pts_entity_name', owner_bare_key, NULL, NULL, true
FROM {{ ref('int_lot_owners') }}
WHERE (is_owned_by_an_entity OR is_owned_by_a_trust) AND dos_id IS NULL

UNION ALL

SELECT DISTINCT
    lot.bbl,
    lot.borough_block,
    'latest_deed_grantee_address',
    grantee.address_key,
    address.owner_names,
    NULL,
    NOT address.is_government_address
    AND address.owner_names <= {{ var('max_address_owner_names') }}
    AND (NOT lot.is_owned_by_an_individual OR named.bbl IS NOT NULL)
FROM {{ ref('int_acris_latest_deed_grantees') }} AS grantee
INNER JOIN {{ ref('int_lot_owners') }} AS lot USING (bbl)
INNER JOIN {{ ref('int_grantee_addresses') }} AS address USING (address_key)
LEFT JOIN {{ ref('int_grantee_address_named_individuals') }} AS named
    ON grantee.address_key = named.address_key AND lot.bbl = named.bbl

UNION ALL

SELECT
    lot.bbl,
    lot.borough_block,
    'nys_process_address',
    address_lot.process_address_key,
    address.owner_names,
    address.nys_entities,
    address.owner_names <= {{ var('max_address_owner_names') }}
FROM {{ ref('int_process_address_lots') }} AS address_lot
INNER JOIN {{ ref('int_lot_owners') }} AS lot USING (bbl)
INNER JOIN {{ ref('int_process_addresses') }} AS address USING (process_address_key)

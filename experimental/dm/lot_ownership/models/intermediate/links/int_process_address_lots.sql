{{ config(materialized='table') }}

-- lots whose owning entity uses a NYS process address, and entity-owned lots at that address, like an owner's
-- office. Only lot owners are counted at each address: a law office there that owns no lots can't link anything.
WITH entity_address AS (
    SELECT
        lot.bbl,
        entity.process_address_key
    FROM {{ ref('int_lot_owners') }} AS lot
    INNER JOIN {{ ref('int_nys_entities') }} AS entity USING (dos_id)
    WHERE entity.process_address_key IS NOT NULL
)

SELECT DISTINCT
    bbl,
    process_address_key
FROM (
    SELECT bbl, process_address_key FROM entity_address
    UNION ALL
    SELECT
        bbl,
        {{ address_key('address', 'zipcode') }}
    FROM {{ ref('int_lot_owners') }}
    WHERE
        (is_owned_by_an_entity OR is_owned_by_a_trust)
        AND {{ address_key('address', 'zipcode') }} IN (SELECT process_address_key FROM entity_address)
)

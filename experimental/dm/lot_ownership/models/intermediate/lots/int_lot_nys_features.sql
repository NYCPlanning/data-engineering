{{ config(materialized='table') }}

-- a lot's owner name matched to NYS entities: exactly first, then without the suffix when the name could be an
-- entity missing it. Kept only when the name matches exactly one DOS ID.
WITH nys_exact AS (
    SELECT
        entity_match_key,
        any_value(dos_id) AS dos_id,
        any_value(entity_name) AS nys_entity_name,
        any_value(process_address_key) AS process_address_key,
        count(*) AS nys_matches
    FROM {{ ref('int_nys_entities') }}
    WHERE entity_match_key IN (SELECT owner_match_key FROM {{ ref('int_lot_spine') }})
    GROUP BY entity_match_key
),

nys_bare AS (
    SELECT
        entity_bare_key,
        any_value(dos_id) AS dos_id,
        any_value(entity_name) AS nys_entity_name,
        any_value(process_address_key) AS process_address_key,
        count(*) AS nys_matches
    FROM {{ ref('int_nys_entities') }}
    WHERE entity_bare_key IN (
        SELECT owner_bare_key FROM {{ ref('int_lot_spine') }} WHERE could_be_entity_without_suffix
    )
    GROUP BY entity_bare_key
),

nys_match AS (
    SELECT
        lot.bbl,
        coalesce(nys_exact.nys_matches, nys_bare.nys_matches) AS nys_matches,
        CASE
            WHEN nys_exact.nys_matches IS NOT NULL THEN 'exact'
            WHEN nys_bare.nys_matches IS NOT NULL THEN 'without suffix'
        END AS nys_match_method,
        coalesce(nys_exact.dos_id, nys_bare.dos_id) AS dos_id,
        coalesce(nys_exact.nys_entity_name, nys_bare.nys_entity_name) AS nys_entity_name,
        coalesce(nys_exact.process_address_key, nys_bare.process_address_key) AS process_address_key
    FROM {{ ref('int_lot_spine') }} AS lot
    LEFT JOIN nys_exact ON lot.owner_match_key = nys_exact.entity_match_key
    LEFT JOIN nys_bare
        ON lot.could_be_entity_without_suffix AND lot.owner_bare_key = nys_bare.entity_bare_key
    WHERE nys_exact.nys_matches IS NOT NULL OR nys_bare.nys_matches IS NOT NULL
)

SELECT
    nys_match.bbl,
    nys_match.nys_matches,
    nys_match.nys_matches = 1 AS has_one_nys_entity,
    nys_match.nys_matches > 1 AS has_several_nys_entities,
    CASE WHEN nys_match.nys_matches = 1 THEN nys_match.nys_match_method END AS nys_match_method,
    CASE WHEN nys_match.nys_matches = 1 THEN nys_match.nys_entity_name END AS nys_entity_name,
    CASE WHEN nys_match.nys_matches = 1 THEN nys_match.dos_id END AS dos_id,
    CASE WHEN nys_match.nys_matches = 1 THEN process_address.nys_entities END AS process_address_nys_entities
FROM nys_match
LEFT JOIN {{ ref('int_nys_process_addresses') }} AS process_address USING (process_address_key)

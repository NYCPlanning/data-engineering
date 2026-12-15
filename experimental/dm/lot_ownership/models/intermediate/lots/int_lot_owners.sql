{{ config(materialized='table') }}

-- each lot's owner kind. Exactly one of the five flags is true, so a null dos_id reads as "owned by a person",
-- not "match failed". An entity is a name with an entity suffix, one that looks like an organization, or one
-- that matches a NYS entity name.
WITH lot AS (
    SELECT
        spine.*,
        nys.nys_matches IS NOT NULL AS matches_a_nys_entity,
        coalesce(nys.has_one_nys_entity, false) AS has_one_nys_entity,
        coalesce(nys.has_several_nys_entities, false) AS has_several_nys_entities,
        nys.nys_match_method,
        nys.nys_entity_name,
        nys.dos_id,
        nys.process_address_nys_entities
    FROM {{ ref('int_lot_spine') }} AS spine
    LEFT JOIN {{ ref('int_lot_nys_features') }} AS nys USING (bbl)
)

SELECT
    * EXCLUDE (
        has_entity_suffix, has_trust_in_name, could_be_entity_without_suffix, looks_like_an_organization,
        matches_a_nys_entity
    ),
    NOT has_public_ownership AND owner_key IS NULL AS has_no_owner_name,
    NOT has_public_ownership AND owner_key IS NOT NULL
    AND (has_entity_suffix OR looks_like_an_organization OR matches_a_nys_entity) AS is_owned_by_an_entity,
    NOT has_public_ownership AND owner_key IS NOT NULL AND has_trust_in_name
    AND NOT (has_entity_suffix OR looks_like_an_organization OR matches_a_nys_entity) AS is_owned_by_a_trust,
    NOT has_public_ownership AND owner_key IS NOT NULL AND NOT has_trust_in_name
    AND NOT (has_entity_suffix OR looks_like_an_organization OR matches_a_nys_entity) AS is_owned_by_an_individual
FROM lot

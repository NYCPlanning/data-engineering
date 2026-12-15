{{ config(materialized='table') }}

-- grantee addresses on latest deeds: how many owner names use each, and whether it's a government's
SELECT
    grantee.address_key,
    count(DISTINCT grantee.bbl) AS lots,
    count(DISTINCT coalesce(CASE WHEN lot.is_owned_by_an_individual THEN lot.owner_person_key END, lot.owner_key))
        AS owner_names,
    -- a government grantee, not a private entity with "NYC" in its name
    bool_or(
        regexp_matches(
            {{ norm_name('grantee.name') }},
            '\b(CITY OF NEW YORK|NEW YORK CITY|NYC|STATE OF NEW YORK|PEOPLE OF THE STATE|UNITED STATES|HOUSING AUTHORITY|TRANSPORTATION AUTHORITY|DEPARTMENT|DEPT)\b'
        )
        AND NOT regexp_matches({{ norm_entity('grantee.name') }}, {{ entity_suffix_pattern() }})
    ) AS is_government_address
FROM {{ ref('int_acris_latest_deed_grantees') }} AS grantee
INNER JOIN {{ ref('int_lot_owners') }} AS lot USING (bbl)
WHERE grantee.address_key IS NOT NULL
GROUP BY grantee.address_key

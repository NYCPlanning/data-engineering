-- each lot's latest deeds, and whether PTS's owner is one of their grantees
WITH latest_deed AS (
    SELECT
        bbl,
        max(deed_date) AS latest_deed_date,
        count(DISTINCT name) AS latest_deed_grantees,
        list(DISTINCT match_key) AS grantee_match_keys,
        list(DISTINCT bare_key) AS grantee_bare_keys,
        list(DISTINCT person_key) AS grantee_person_keys
    FROM {{ ref('int_acris_latest_deed_grantees') }}
    GROUP BY bbl
)

SELECT
    lot.bbl,
    lot.borough IN ('{{ var("acris_boroughs").keys() | join("', '") }}') AS has_acris_coverage,
    latest_deed.latest_deed_date,
    latest_deed.latest_deed_grantees,
    CASE WHEN latest_deed.bbl IS NOT NULL
        THEN list_contains(latest_deed.grantee_match_keys, lot.owner_match_key)
        OR list_contains(latest_deed.grantee_bare_keys, lot.owner_bare_key)
        OR list_contains(latest_deed.grantee_person_keys, lot.owner_person_key)
    END AS is_pts_owner_a_latest_grantee
FROM {{ ref('int_lot_spine') }} AS lot
LEFT JOIN latest_deed USING (bbl)

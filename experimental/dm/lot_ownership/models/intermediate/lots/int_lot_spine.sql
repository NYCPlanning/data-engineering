{{ config(materialized='table') }}

{%- set no_owner = "('UNAVAILABLE OWNER', 'NAME NOT ON FILE', 'UNKNOWN')" %}
{%- set entity_words = "REALTY|ASSOC|ASSOCIATES|HOLDINGS?|PROPERTIES|PROPERTY|MANAGEMENT|DEVELOPMENT|HOUSING|GROUP|PARTNERS|ENTERPRISES|EQUITIES|CAPITAL|VENTURES|OWNERS?" %}
{%- set organization_words = "CORPETC|UNIVERSITY|COLLEGE|SCHOOL|CHURCH|HOSPITAL|SERVICE|SOCIETY|FOUNDATION|ASSOCIATION|AUTHORITY|CENTER|INSTITUTE|CONGREGATION|DEPARTMENT|TRUSTEES|NYS|NYC|UNITED STATES|STATE OF NEW YORK|CITY OF NEW YORK|HDFC|FUND" %}

SELECT
    bbl,
    left(bbl, 6) AS borough_block,
    borough,
    block,
    lot,
    address,
    zipcode,
    cd,
    bldgclass,
    landuse,
    unitsres,
    ownertype,
    ownername,
    -- placeholders PTS uses when it has no owner, mostly on condo billing lots
    CASE WHEN {{ norm_name('ownername') }} NOT IN {{ no_owner }} THEN {{ norm_entity('ownername') }} END AS owner_key,
    CASE WHEN {{ norm_name('ownername') }} NOT IN {{ no_owner }} THEN {{ person_key('ownername') }} END
        AS owner_person_key,
    {{ match_key('ownername') }} AS owner_match_key,
    {{ bare_key('ownername') }} AS owner_bare_key,
    -- names that could be an entity missing its suffix. People in PTS are mostly "LAST, FIRST".
    ownername NOT LIKE '%,%'
    AND regexp_matches({{ norm_name('ownername') }}, '[0-9]|\b({{ entity_words }})\b')
        AS could_be_entity_without_suffix,
    -- institutions and government bodies PLUTO doesn't mark public, which aren't people either
    ownername NOT LIKE '%,%'
    AND regexp_matches({{ norm_name('ownername') }}, '[0-9]|\b({{ entity_words }}|{{ organization_words }})\b')
        AS looks_like_an_organization,
    -- PLUTO's C, M, and O come from COLP. X only means fully tax exempt, which includes private institutions,
    -- so those lots are still classified by owner name.
    coalesce(ownertype IN ('C', 'M', 'O'), false) AS has_public_ownership,
    coalesce(ownertype = 'X', false) AS is_fully_tax_exempt,
    -- a condo billing lot's owner name is a placeholder, sponsor, or board, not the unit owners
    condono IS NOT NULL AS is_condo_billing_lot,
    regexp_matches({{ norm_entity('ownername') }}, {{ entity_suffix_pattern() }}) AS has_entity_suffix,
    regexp_matches({{ norm_name('ownername') }}, '\bTRUST\b') AS has_trust_in_name
FROM {{ ref('stg_pluto') }}

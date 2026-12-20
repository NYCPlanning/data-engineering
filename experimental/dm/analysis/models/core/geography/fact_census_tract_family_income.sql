SELECT
    boroct2020,
    family_type,
    has_own_children,
    income_low,
    income_high,
    families,
    families_moe
FROM {{ ref('stg_acs__family_income_by_children') }}
-- drops the two water tracts, which have no families
WHERE boroct2020 IN (SELECT boroct2020 FROM {{ ref('int_census_tract_spine') }})

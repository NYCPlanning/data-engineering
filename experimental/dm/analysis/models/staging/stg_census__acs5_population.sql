-- ACS 5-year total population (B01003) by tract and by county, one row per vintage and area. Only vintages ending
-- 2020 or later, which use 2020 tracts. The Census Bureau marks county totals' margin of error -555555555: the
-- totals are set to its county population estimates, so they have no sampling error. They're 0 here.
{%- set years = range(2020, 2025) %}
WITH unioned AS (
{%- for year in years %}
    SELECT {{ year }} AS acs_end_year, 'census_tract' AS geography, *
    FROM {{ source('sources', 'census_acs5_' ~ year ~ '_b01003_tract') }}
    UNION ALL BY NAME
    SELECT {{ year }} AS acs_end_year, 'borough' AS geography, *
    FROM {{ source('sources', 'census_acs5_' ~ year ~ '_b01003_county') }}
    {%- if not loop.last %}
    UNION ALL BY NAME
    {%- endif %}
{%- endfor %}
)

SELECT
    acs_end_year,
    geography,
    CASE county WHEN '061' THEN '1' WHEN '005' THEN '2' WHEN '047' THEN '3' WHEN '081' THEN '4' WHEN '085' THEN '5' END
    || coalesce(tract, '') AS geoid,
    B01003_001E::integer AS estimate,
    greatest(B01003_001M::integer, 0) AS margin_of_error
FROM unioned

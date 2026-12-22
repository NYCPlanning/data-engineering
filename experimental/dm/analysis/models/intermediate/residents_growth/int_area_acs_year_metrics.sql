-- ACS 5-year population for every area smaller than the city, one row per vintage. Tracts and boroughs (counties)
-- come straight from the Census Bureau. NTAs and CDTAs are sums of their tracts, with margins of error combined as
-- the square root of the sum of squares, the Census Bureau's approximation for sums. Each vintage covers five years
-- ending in acs_end_year, so acs_middle_year is the year a chart can draw it at.
{%- set tract_areas = {'nta': 'spine.nta2020', 'cdta': 'spine.cdta2020'} %}
WITH areas AS (
    SELECT acs_end_year, geography, geoid, estimate AS population, margin_of_error AS population_moe
    FROM {{ ref('stg_census__acs5_population') }}
{%- for geography, key in tract_areas.items() %}
    UNION ALL
    SELECT
        acs.acs_end_year,
        '{{ geography }}' AS geography,
        {{ key }} AS geoid,
        sum(acs.estimate) AS population,
        round(sqrt(sum(acs.margin_of_error ^ 2))) AS population_moe
    FROM {{ ref('stg_census__acs5_population') }} AS acs
    INNER JOIN {{ ref('int_census_tract_spine') }} AS spine ON acs.geoid = spine.boroct2020
    WHERE acs.geography = 'census_tract'
    GROUP BY acs.acs_end_year, {{ key }}
{%- endfor %}
)

SELECT
    geography,
    geoid,
    acs_end_year,
    acs_end_year - 4 AS acs_start_year,
    acs_end_year - 2 AS acs_middle_year,
    population::integer AS population,
    population_moe::integer AS population_moe
FROM areas

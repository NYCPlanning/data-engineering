-- The hand-made 2010 and 2020 city populations should match PFF's census tracts summed.
WITH pff AS (
    SELECT
        census_year,
        sum(value) AS population
    FROM {{ ref('stg_pff__decennial') }}
    WHERE geography = 'census_tract' AND pff_variable = 'pop1'
    GROUP BY census_year
)

SELECT
    pff.census_year,
    pff.population AS pff_population,
    historical.population
FROM pff
LEFT JOIN {{ ref('fact_city_census_year') }} AS historical ON pff.census_year = historical.census_year
WHERE historical.population IS DISTINCT FROM pff.population

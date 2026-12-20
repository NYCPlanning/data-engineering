-- ACS 2020-2024 population from Census Bureau tracts, and summed to NTAs and CDTAs, should equal Population
-- FactFinder's estimates. Margins of error aren't compared: the two round their sums differently, by up to 9.
WITH pff AS (
    SELECT geography, geoid, estimate AS population
    FROM {{ ref('stg_pff__acs') }}
    WHERE pff_variable = 'pop' AND geography IN ('census_tract', 'nta', 'cdta')
),

acs AS (
    SELECT geography, geoid, population
    FROM {{ ref('fact_area_acs_year') }}
    WHERE acs_end_year = 2024 AND geography IN ('census_tract', 'nta', 'cdta')
)

SELECT
    coalesce(acs.geography, pff.geography) AS geography,
    coalesce(acs.geoid, pff.geoid) AS geoid,
    acs.population,
    pff.population AS pff_population
FROM acs
FULL JOIN pff ON acs.geography = pff.geography AND acs.geoid = pff.geoid
WHERE acs.population IS DISTINCT FROM pff.population

-- The 2020 counts summed from Census Bureau tracts should equal Population FactFinder's for every tract, NTA, CDTA,
-- and borough. A row here means one source changed, or a tract landed in the wrong area.
WITH pff AS (
    SELECT
        geography,
        geoid,
        max(value) FILTER (WHERE pff_variable = 'pop1') AS population,
        max(value) FILTER (WHERE pff_variable = 'hunits') AS housing_units
    FROM {{ ref('stg_pff__decennial') }}
    WHERE census_year = 2020 AND geography IN ('census_tract', 'nta', 'cdta', 'borough')
    GROUP BY geography, geoid
),

census AS (
    SELECT geography, geoid, population, housing_units
    FROM {{ ref('fact_area_census_year') }}
    WHERE census_year = 2020 AND geography IN ('census_tract', 'nta', 'cdta', 'borough')
)

SELECT
    coalesce(census.geography, pff.geography) AS geography,
    coalesce(census.geoid, pff.geoid) AS geoid,
    census.population,
    pff.population AS pff_population,
    census.housing_units,
    pff.housing_units AS pff_housing_units
FROM census
FULL JOIN pff ON census.geography = pff.geography AND census.geoid = pff.geoid
WHERE census.population IS DISTINCT FROM pff.population OR census.housing_units IS DISTINCT FROM pff.housing_units

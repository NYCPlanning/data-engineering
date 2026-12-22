-- Borough census counts from the Census Bureau's estimate files add up to the city counts from Population FactFinder.
WITH boroughs AS (
    SELECT
        sum(population_2000_census) AS population_2000,
        sum(population_2010_census) AS population_2010,
        sum(population_2020_census) AS population_2020
    FROM {{ ref('dim_borough') }}
)

SELECT city.census_year, city.population, boroughs.*
FROM {{ ref('fact_city_census_year') }} AS city
CROSS JOIN boroughs
WHERE (city.census_year = 2000 AND city.population <> boroughs.population_2000)
    OR (city.census_year = 2010 AND city.population <> boroughs.population_2010)
    OR (city.census_year = 2020 AND city.population <> boroughs.population_2020)

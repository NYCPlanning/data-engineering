-- A decade's population change runs from the census before its start_year to the one in its end_year,
-- e.g. 1920 to 1930 for 1921-1930.
WITH census AS (
    SELECT * FROM {{ ref('stg_dcp__census_population') }}
),

decades AS (
    SELECT * FROM {{ ref('stg_dcp__housing_completions_by_decade') }}
)

SELECT
    decades.decade,
    census_start.population AS population_start,
    census_end.population AS population_end,
    census_end.population - census_start.population AS population_change,
    coalesce(census_end.population_adjusted_for_undercount, census_end.population)
    - coalesce(census_start.population_adjusted_for_undercount, census_start.population)
        AS population_change_as_published
FROM decades
INNER JOIN census AS census_start ON decades.start_year - 1 = census_start.census_year
INNER JOIN census AS census_end ON decades.end_year = census_end.census_year

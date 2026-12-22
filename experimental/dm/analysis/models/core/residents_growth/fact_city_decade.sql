WITH decades AS (
    SELECT * FROM {{ ref('stg_dcp__housing_completions_by_decade') }}
),

population AS (
    SELECT * FROM {{ ref('int_city_decade_population_metrics') }}
)

SELECT
    decades.decade,
    decades.start_year,
    decades.end_year,
    population.population_start,
    population.population_end,
    population.population_change,
    population.population_change_as_published,
    decades.housing_completions
FROM decades
INNER JOIN population ON decades.decade = population.decade

-- DCP estimate, backtested: the method in int_nta_population_modeled, run from the 2010 census to April 1, 2020 and
-- compared with the 2020 census count. One row per NTA. The controlled estimate scales each borough's NTAs to add up
-- to the borough's 2020 census count, which isolates the error in how housing splits a borough among its NTAs.
WITH census AS (
    SELECT
        geoid AS nta2020,
        max(population) FILTER (WHERE census_year = 2010) AS population_2010_census,
        max(population) FILTER (WHERE census_year = 2020) AS population_2020_census,
        max(housing_units) FILTER (WHERE census_year = 2010) AS housing_units_2010_census,
        max(population_in_households) FILTER (WHERE census_year = 2010) AS population_in_households_2010_census,
        max(group_quarters_population) FILTER (WHERE census_year = 2010) AS group_quarters_population_2010_census
    FROM {{ ref('int_area_census_year_metrics') }}
    WHERE geography = 'nta' AND census_year IN (2010, 2020)
    GROUP BY geoid
),

built AS (
    SELECT
        nta2020,
        max(housing_units_from_2020_census) FILTER (WHERE as_of_date = DATE '2020-04-01')
        - max(housing_units_from_2020_census) FILTER (WHERE as_of_date = DATE '2010-04-01') AS net_units_built
    FROM {{ ref('int_nta_date_housing_metrics') }}
    GROUP BY nta2020
),

estimates AS (
    SELECT
        census.*,
        spine.boro_code,
        built.net_units_built,
        coalesce(
            (census.housing_units_2010_census + built.net_units_built)
            * census.population_in_households_2010_census / nullif(census.housing_units_2010_census, 0),
            0
        ) + census.group_quarters_population_2010_census AS population_2020_modeled_before_control
    FROM census
    INNER JOIN built ON census.nta2020 = built.nta2020
    INNER JOIN {{ ref('int_nta_spine') }} AS spine ON census.nta2020 = spine.nta2020
)

SELECT
    *,
    population_2020_modeled_before_control
    * sum(population_2020_census) OVER (PARTITION BY boro_code)
    / sum(population_2020_modeled_before_control) OVER (PARTITION BY boro_code) AS population_2020_modeled,
    100.0 * (population_2020_modeled_before_control / nullif(population_2020_census, 0) - 1)
        AS population_2020_modeled_before_control_error_pct,
    100.0 * (population_2020_modeled / nullif(population_2020_census, 0) - 1) AS population_2020_modeled_error_pct
FROM estimates

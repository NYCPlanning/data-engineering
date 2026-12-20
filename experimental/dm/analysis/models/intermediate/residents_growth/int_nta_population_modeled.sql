-- DCP estimate of each NTA's population after the 2020 census. The Census Bureau's borough estimates are split among
-- each borough's NTAs by the housing-unit method: housing units on each date times the 2020 census household
-- population per housing unit, plus the 2020 group quarters population. Housing units are the 2020 census count plus
-- Housing Database net completions since.
--
-- Dates are the census (April 1, 2020), July 1 of each year with a borough estimate, and December 31, 2025. The last
-- has no borough estimate yet, so it carries the July 1, 2025 figure forward by the housing-unit method's own change.
--
-- The 90% range combines two errors as the square root of the sum of their squares, treating them as independent:
--   split: grows in a straight line from 0 at the census to the backtest's 10-year error, the error 90% of NTAs with
--          1,000+ people fell within when the method ran from 2010 to 2020, controlled to true borough totals.
--   borough: how far the Census Bureau's borough estimates were off at the same time since the census
--            (int_area_population_estimate_drift).
{%- set estimate_dates = ['2020-04-01', '2020-07-01', '2021-07-01', '2022-07-01', '2023-07-01', '2024-07-01',
    '2025-07-01', '2025-12-31'] %}
WITH split_error AS (
    SELECT quantile_cont(abs(population_2020_modeled_error_pct), 0.9) AS error_pct_10_years
    FROM {{ ref('int_nta_population_modeled_backtest') }}
    WHERE population_2010_census >= 1000 AND population_2020_census >= 1000
),

census AS (
    SELECT
        geoid AS nta2020,
        population AS population_2020_census,
        housing_units AS housing_units_2020_census,
        population_in_households AS population_in_households_2020_census,
        group_quarters_population AS group_quarters_population_2020_census
    FROM {{ ref('int_area_census_year_metrics') }}
    WHERE geography = 'nta' AND census_year = 2020
),

housing AS (
    {{ housing_units_by_date('int_nta_spine', 'nta2020', 'nta', dates=estimate_dates) | indent(4) }}
),

before_control AS (
    SELECT
        housing.nta2020,
        spine.boro_code,
        housing.as_of_date,
        date_diff('day', DATE '2020-04-01', housing.as_of_date) / 365.25 AS years_since_census,
        housing.housing_units_from_2020_census AS housing_units_modeled,
        -- NTAs with no housing units in 2020 (parks, airports, cemeteries) get only their group quarters population
        coalesce(
            housing.housing_units_from_2020_census
            * census.population_in_households_2020_census / nullif(census.housing_units_2020_census, 0),
            0
        ) + census.group_quarters_population_2020_census AS population_modeled_before_control
    FROM housing
    INNER JOIN census ON housing.nta2020 = census.nta2020
    INNER JOIN {{ ref('int_nta_spine') }} AS spine ON housing.nta2020 = spine.nta2020
),

borough_estimates AS (
    SELECT
        boro_code,
        make_date(estimate_year, 7, 1) AS as_of_date,
        population_estimate
    FROM {{ ref('int_borough_year_population_estimates') }}
    WHERE estimate_year >= 2020
),

controlled AS (
    SELECT
        estimate.*,
        borough.population_estimate IS NOT NULL AS is_controlled_to_borough_estimate,
        CASE
            WHEN estimate.as_of_date = DATE '2020-04-01' THEN estimate.population_modeled_before_control
            ELSE estimate.population_modeled_before_control * borough.population_estimate
                / sum(estimate.population_modeled_before_control) OVER (
                    PARTITION BY estimate.boro_code, estimate.as_of_date
                )
        END AS population_controlled
    FROM before_control AS estimate
    LEFT JOIN borough_estimates AS borough
        ON estimate.boro_code = borough.boro_code AND estimate.as_of_date = borough.as_of_date
),

carried_forward AS (
    SELECT
        *,
        coalesce(
            population_controlled,
            -- carry the latest controlled estimate forward by the housing-unit method's change since
            last_value(population_controlled IGNORE NULLS) OVER latest
            * coalesce(
                population_modeled_before_control
                / nullif(
                    last_value(
                        CASE WHEN population_controlled IS NOT NULL THEN population_modeled_before_control END
                        IGNORE NULLS
                    ) OVER latest,
                    0
                ),
                1
            )
        ) AS population_modeled
    FROM controlled
    WINDOW latest AS (PARTITION BY nta2020 ORDER BY as_of_date ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
),

-- the borough estimates' drift at each date, interpolated between its July 1 points and 0 at the census
drift_points AS (
    SELECT geoid::integer AS boro_code, years_since_census, drift_share
    FROM {{ ref('int_area_population_estimate_drift') }}
    WHERE geography = 'borough'
    UNION ALL
    SELECT boro_code, 0.0, 0.0 FROM (SELECT DISTINCT boro_code FROM before_control)
),

borough_drift AS (
    SELECT
        estimate.boro_code,
        estimate.as_of_date,
        arg_max(point.drift_share, point.years_since_census) FILTER (
            WHERE point.years_since_census <= estimate.years_since_census
        ) AS drift_before,
        max(point.years_since_census) FILTER (WHERE point.years_since_census <= estimate.years_since_census)
            AS time_before,
        arg_min(point.drift_share, point.years_since_census) FILTER (
            WHERE point.years_since_census >= estimate.years_since_census
        ) AS drift_after,
        min(point.years_since_census) FILTER (WHERE point.years_since_census >= estimate.years_since_census)
            AS time_after,
        any_value(estimate.years_since_census) AS years_since_census
    FROM (SELECT DISTINCT boro_code, as_of_date, years_since_census FROM before_control) AS estimate
    INNER JOIN drift_points AS point ON estimate.boro_code = point.boro_code
    GROUP BY estimate.boro_code, estimate.as_of_date
),

ranges AS (
    SELECT
        estimate.*,
        split_error.error_pct_10_years * estimate.years_since_census / 10 AS split_range_pct,
        100.0 * CASE
            WHEN drift.time_after = drift.time_before THEN drift.drift_before
            ELSE drift.drift_before + (drift.drift_after - drift.drift_before)
                * (drift.years_since_census - drift.time_before) / (drift.time_after - drift.time_before)
        END AS borough_range_pct,
        sqrt(split_range_pct ^ 2 + borough_range_pct ^ 2) AS population_modeled_range_pct
    FROM carried_forward AS estimate
    INNER JOIN borough_drift AS drift ON estimate.boro_code = drift.boro_code AND estimate.as_of_date = drift.as_of_date
    CROSS JOIN split_error
)

SELECT
    nta2020,
    as_of_date,
    years_since_census,
    is_controlled_to_borough_estimate,
    housing_units_modeled,
    round(population_modeled_before_control)::integer AS population_modeled_before_control,
    round(population_modeled)::integer AS population_modeled,
    round(population_modeled * (1 - population_modeled_range_pct / 100))::integer AS population_modeled_low,
    round(population_modeled * (1 + population_modeled_range_pct / 100))::integer AS population_modeled_high,
    split_range_pct,
    borough_range_pct,
    population_modeled_range_pct
FROM ranges

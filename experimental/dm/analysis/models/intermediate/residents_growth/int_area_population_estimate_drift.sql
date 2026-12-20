-- DCP method on Census Bureau data: how far the Census Bureau's published estimates were off, by years since the
-- census, for the city and each borough. Drift is the gap between each estimate as published before the next census
-- and its revised (intercensal) value, as a share of the revised value. At each time since the census, the larger of
-- the 2000s and 2010s gaps is kept. Estimates are for July 1, so the times are 0.25, 1.25, ... 9.25 years.
WITH boroughs AS (
    SELECT
        'borough' AS geography,
        boro_code::varchar AS geoid,
        estimate_year,
        population_estimate,
        postcensal_estimate
    FROM {{ ref('int_borough_year_population_estimates') }}
    WHERE postcensal_estimate IS NOT NULL
),

city AS (
    SELECT
        'city' AS geography,
        '0' AS geoid,
        estimate_year,
        sum(population_estimate) AS population_estimate,
        sum(postcensal_estimate) AS postcensal_estimate
    FROM boroughs
    GROUP BY estimate_year
    HAVING count(*) = 5
),

gaps AS (
    SELECT
        geography,
        geoid,
        round(date_diff('day', make_date(estimate_year // 10 * 10, 4, 1), make_date(estimate_year, 7, 1)) / 365.25, 2)
            AS years_since_census,
        abs(population_estimate - postcensal_estimate) / population_estimate AS drift_share
    FROM (SELECT * FROM boroughs UNION ALL SELECT * FROM city)
)

SELECT
    geography,
    geoid,
    years_since_census,
    max(drift_share) AS drift_share
FROM gaps
GROUP BY geography, geoid, years_since_census

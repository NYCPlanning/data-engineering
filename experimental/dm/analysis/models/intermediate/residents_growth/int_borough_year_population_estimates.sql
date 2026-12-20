-- One estimate per borough and year, from the newest series that covers the year: each decade's intercensal
-- estimates, then Vintage 2025 from 2020. July 1, 2010 is in both intercensal series. The 2010-2020 series is newer
-- and starts from the 2010 census, so it's the one used. Components of change exist only from 2020. Intercensal
-- years also get the estimate as published before the revision.
WITH estimates AS (
SELECT
    * EXCLUDE (estimates_base_2020),
    'Vintage 2025' AS estimate_series
FROM {{ ref('stg_census__pep_vintage_2025') }}

UNION ALL BY NAME

SELECT
    boro_code,
    estimate_year,
    population_estimate,
    'Intercensal 2010-2020' AS estimate_series
FROM {{ ref('stg_census__pep_intercensal_2010_2020') }}

UNION ALL BY NAME

SELECT
    boro_code,
    estimate_year,
    population_estimate,
    'Intercensal 2000-2010' AS estimate_series
FROM {{ ref('stg_census__pep_intercensal_2000_2010') }}
WHERE estimate_year < 2010
)

SELECT
    estimates.*,
    postcensal.postcensal_estimate,
    postcensal.postcensal_vintage
FROM estimates
LEFT JOIN {{ ref('int_borough_year_postcensal_estimates') }} AS postcensal
    ON estimates.boro_code = postcensal.boro_code AND estimates.estimate_year = postcensal.estimate_year

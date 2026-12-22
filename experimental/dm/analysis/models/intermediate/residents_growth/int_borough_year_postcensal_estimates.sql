-- Each year's estimate as it stood in the last yearly vintage before its decade's intercensal revision.
SELECT
    boro_code,
    estimate_year,
    population_estimate AS postcensal_estimate,
    'Vintage 2009' AS postcensal_vintage
FROM {{ ref('stg_census__pep_vintage_2009') }}

UNION ALL

SELECT
    boro_code,
    estimate_year,
    population_estimate AS postcensal_estimate,
    'Vintage 2020' AS postcensal_vintage
FROM {{ ref('stg_census__pep_vintage_2020') }}
WHERE estimate_year < 2020

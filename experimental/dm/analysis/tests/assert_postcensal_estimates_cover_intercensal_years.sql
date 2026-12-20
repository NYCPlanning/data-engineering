-- Every intercensal year has a postcensal estimate to compare, and no Vintage 2025 year does.
SELECT boro_code, estimate_year, estimate_series, postcensal_estimate
FROM {{ ref('fact_borough_population_estimate') }}
WHERE (estimate_series LIKE 'Intercensal%') <> (postcensal_estimate IS NOT NULL)

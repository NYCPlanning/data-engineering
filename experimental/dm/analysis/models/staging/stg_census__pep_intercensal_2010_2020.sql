-- NYC's five counties, one row per borough and July 1 estimate year, 2010-2019. YEAR 1 is the April 1, 2010
-- estimates base and YEAR 12 the April 1, 2020 census, so neither is a July 1 estimate.
WITH boroughs AS (
    SELECT
        CASE COUNTY WHEN '061' THEN 1 WHEN '005' THEN 2 WHEN '047' THEN 3 WHEN '081' THEN 4 WHEN '085' THEN 5 END
            AS boro_code,
        YEAR::integer AS year_code,
        POPESTIMATE::integer AS population
    FROM {{ source('sources', 'census_pep_cc_est2020int_36') }}
    WHERE COUNTY IN ('005', '047', '061', '081', '085')
)

SELECT
    estimates.boro_code,
    estimates.year_code + 2008 AS estimate_year,
    estimates.population AS population_estimate,
    bases.population AS estimates_base_2010
FROM boroughs AS estimates
INNER JOIN boroughs AS bases ON estimates.boro_code = bases.boro_code AND bases.year_code = 1
WHERE estimates.year_code BETWEEN 2 AND 11

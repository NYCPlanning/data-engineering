-- NYC's five counties, one row per borough and July 1 estimate year, 2010-2019, as published in Vintage 2020.
WITH boroughs AS (
    SELECT
        CASE COUNTY WHEN '061' THEN 1 WHEN '005' THEN 2 WHEN '047' THEN 3 WHEN '081' THEN 4 WHEN '085' THEN 5 END
            AS boro_code,
        *
    FROM {{ source('sources', 'census_pep_co_est2020') }}
    WHERE STATE = '36' AND COUNTY IN ('005', '047', '061', '081', '085')
)

SELECT
    boroughs.boro_code,
    years.estimate_year,
    CASE years.estimate_year
    {%- for year in range(2010, 2020) %}
        WHEN {{ year }} THEN boroughs.POPESTIMATE{{ year }}
    {%- endfor %}
    END::integer AS population_estimate
FROM boroughs
CROSS JOIN range(2010, 2020) AS years (estimate_year)

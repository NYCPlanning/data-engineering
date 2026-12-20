-- NYC's five counties, one row per borough and July 1 estimate year, 2000-2009, as published in Vintage 2009.
WITH boroughs AS (
    SELECT
        CASE COUNTY WHEN '061' THEN 1 WHEN '005' THEN 2 WHEN '047' THEN 3 WHEN '081' THEN 4 WHEN '085' THEN 5 END
            AS boro_code,
        *
    FROM {{ source('sources', 'census_pep_co_est2009') }}
    WHERE STATE = '36' AND COUNTY IN ('005', '047', '061', '081', '085')
)

SELECT
    boroughs.boro_code,
    years.estimate_year,
    CASE years.estimate_year
    {%- for year in range(2000, 2010) %}
        WHEN {{ year }} THEN boroughs.POPESTIMATE{{ year }}
    {%- endfor %}
    END::integer AS population_estimate,
    boroughs.CENSUS2000POP::integer AS census_2000
FROM boroughs
CROSS JOIN range(2000, 2010) AS years (estimate_year)

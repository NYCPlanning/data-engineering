-- NYC's five counties, one row per borough and July 1 estimate year, 2000-2010.
WITH boroughs AS (
    SELECT
        CASE COUNTY WHEN '61' THEN 1 WHEN '5' THEN 2 WHEN '47' THEN 3 WHEN '81' THEN 4 WHEN '85' THEN 5 END AS boro_code,
        *
    FROM {{ source('sources', 'census_pep_co_est00int') }}
    WHERE STATE = '36' AND COUNTY IN ('5', '47', '61', '81', '85')
)

SELECT
    boroughs.boro_code,
    years.estimate_year,
    CASE years.estimate_year
    {%- for year in range(2000, 2011) %}
        WHEN {{ year }} THEN boroughs.POPESTIMATE{{ year }}
    {%- endfor %}
    END::integer AS population_estimate,
    boroughs.ESTIMATESBASE2000::integer AS estimates_base_2000
FROM boroughs
CROSS JOIN range(2000, 2011) AS years (estimate_year)

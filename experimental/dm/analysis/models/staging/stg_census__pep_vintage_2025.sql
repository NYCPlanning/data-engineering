-- NYC's five counties, one row per borough and estimate year. Each year's components run from July 1 of the
-- year before to June 30, except 2020, which starts at the April 1, 2020 estimates base.
WITH boroughs AS (
    SELECT
        CASE COUNTY WHEN '061' THEN 1 WHEN '005' THEN 2 WHEN '047' THEN 3 WHEN '081' THEN 4 WHEN '085' THEN 5 END
            AS boro_code,
        *
    FROM {{ source('sources', 'census_pep_co_est2025') }}
    WHERE STATE = '36' AND COUNTY IN ('005', '047', '061', '081', '085')
)

SELECT
    boroughs.boro_code,
    years.estimate_year,
{%- for column, name in [
    ('POPESTIMATE', 'population_estimate'), ('NPOPCHG', 'population_change'), ('BIRTHS', 'births'),
    ('DEATHS', 'deaths'), ('NATURALCHG', 'natural_change'), ('INTERNATIONALMIG', 'net_international_migration'),
    ('DOMESTICMIG', 'net_domestic_migration'), ('NETMIG', 'net_migration'), ('RESIDUAL', 'residual'),
] %}
    CASE years.estimate_year
    {%- for year in range(2020, 2026) %}
        WHEN {{ year }} THEN boroughs.{{ column }}{{ year }}
    {%- endfor %}
    END::integer AS {{ name }},
{%- endfor %}
    boroughs.ESTIMATESBASE2020::integer AS estimates_base_2020
FROM boroughs
CROSS JOIN range(2020, 2026) AS years (estimate_year)

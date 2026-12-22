-- One row per 2020 tract, with table P12's ages summed across sex into five groups. P12_002N and P12_026N are the
-- male and female totals, and the cells after each run from under 5 to 85 and over in the same order.
{%- set age_groups = {
    'under_18': (3, 6),
    '18_24': (7, 10),
    '25_44': (11, 14),
    '45_64': (15, 19),
    '65_plus': (20, 25),
} %}
SELECT
    CASE county WHEN '061' THEN '1' WHEN '005' THEN '2' WHEN '047' THEN '3' WHEN '081' THEN '4' WHEN '085' THEN '5' END
    || tract AS boroct2020,
    P12_001N::integer AS population,
{%- for group, (first, last) in age_groups.items() %}
    (
    {%- for cell in range(first, last + 1) %}
        P12_{{ '%03d' % cell }}N::integer + P12_{{ '%03d' % (cell + 24) }}N::integer{{ " +" if not loop.last }}
    {%- endfor %}
    ) AS population_age_{{ group }}{{ "," if not loop.last }}
{%- endfor %}
FROM {{ source('sources', 'census_dec_2020_dhc_p12_tract') }}

{#- output column -> summed variables. A margin of error for a sum is the square root of the summed squared
    margins, the Census Bureau's approximation. -#}
{%- set measures = {
    'population': ['B01003_001'],
    'households': ['B11001_001'],
    'family_households': ['B11001_002'],
    'housing_units': ['B25002_001'],
    'vacant_units': ['B25002_003'],
    'owner_households': ['B25003_002'],
    'renter_households': ['B25003_003'],
    'median_household_income': ['B19013_001'],
    'median_family_income': ['B19113_001'],
    'median_gross_rent': ['B25064_001'],
    'renter_households_rent_share_computed': ['B25070_002', 'B25070_003', 'B25070_004', 'B25070_005', 'B25070_006', 'B25070_007', 'B25070_008', 'B25070_009', 'B25070_010'],
    'renter_households_rent_burdened': ['B25070_007', 'B25070_008', 'B25070_009', 'B25070_010'],
    'renter_households_severely_rent_burdened': ['B25070_010'],
} -%}
SELECT
    acs_year,
    puma,
{%- for name, variables in measures.items() %}
    {%- set filter = "variable IN ('" ~ variables | join("', '") ~ "')" %}
    sum(estimate) FILTER (WHERE {{ filter }}) AS {{ name }},
    {%- if variables | length == 1 %}
    max(moe) FILTER (WHERE {{ filter }}) AS {{ name }}_moe{{ "," if not loop.last }}
    {%- else %}
    sqrt(sum(moe ^ 2) FILTER (WHERE {{ filter }})) AS {{ name }}_moe{{ "," if not loop.last }}
    {%- endif %}
{%- endfor %}
FROM {{ ref('stg_acs__puma_1y') }}
GROUP BY acs_year, puma

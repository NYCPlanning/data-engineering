{#- B19131's 16 income brackets, in the order they repeat under each family type. The top one has no upper bound. -#}
{%- set brackets = [
    [0, 10000], [10000, 15000], [15000, 20000], [20000, 25000], [25000, 30000], [30000, 35000], [35000, 40000],
    [40000, 45000], [45000, 50000], [50000, 60000], [60000, 75000], [75000, 100000], [100000, 125000],
    [125000, 150000], [150000, 200000], [200000, none],
] -%}
{#- The variable number of each block's first bracket -#}
{%- set blocks = [
    ['married_couple', true, 4], ['married_couple', false, 21],
    ['male_householder', true, 40], ['male_householder', false, 57],
    ['female_householder', true, 75], ['female_householder', false, 92],
] -%}
-- NYC census tracts only, one row per tract, family type, presence of own children, and income bracket
WITH tracts AS (
    SELECT *
    FROM {{ source('sources', 'acs_b19131_2024') }}
    WHERE GEO_ID LIKE '1400000US36%' AND substr(GEO_ID, 12, 3) IN ('005', '047', '061', '081', '085')
),

variables (variable_number, family_type, has_own_children, income_low, income_high) AS (
    VALUES
{%- for family_type, has_own_children, first in blocks %}
{%- set outer_loop = loop %}
{%- for low, high in brackets %}
        ({{ first + loop.index0 }}, '{{ family_type }}', {{ has_own_children }}, {{ low }}, {{ high if high is not none else 'NULL' }}){{ "," if not (outer_loop.last and loop.last) }}
{%- endfor %}
{%- endfor %}
),

estimates AS (
    UNPIVOT tracts ON COLUMNS('^B19131_E') INTO NAME variable VALUE families
),

margins AS (
    UNPIVOT tracts ON COLUMNS('^B19131_M') INTO NAME variable VALUE families_moe
)

SELECT
    -- labs-style tract id: borough code then the 6-digit tract
    CASE substr(estimates.GEO_ID, 12, 3)
        WHEN '061' THEN '1' WHEN '005' THEN '2' WHEN '047' THEN '3' WHEN '081' THEN '4' WHEN '085' THEN '5'
    END || right(estimates.GEO_ID, 6) AS boroct2020,
    variables.family_type,
    variables.has_own_children,
    variables.income_low,
    variables.income_high,
    estimates.families,
    margins.families_moe
FROM estimates
INNER JOIN variables ON right(estimates.variable, 3)::integer = variables.variable_number
INNER JOIN margins
    ON estimates.GEO_ID = margins.GEO_ID AND right(estimates.variable, 3) = right(margins.variable, 3)

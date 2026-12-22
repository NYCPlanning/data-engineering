-- B19131 isn't in PFF, so its families with children are summed from tracts, which nest in NTAs
WITH families_with_children AS (
    SELECT
        spine.nta2020,
        sum(tract.families_with_children_acs) AS families_with_children_acs,
        sum(tract.families_with_children_below_tcol_median_cost_acs) AS families_with_children_below_tcol_median_cost_acs,
        any_value(tract.tcol_families_with_children_threshold) AS tcol_families_with_children_threshold
    FROM {{ ref('int_census_tract_acs_metrics') }} AS tract
    INNER JOIN {{ ref('int_census_tract_spine') }} AS spine ON tract.boroct2020 = spine.boroct2020
    GROUP BY spine.nta2020
),

pff AS (
    SELECT
        geoid AS nta2020,
        {{ household_income_metrics() }},
        {{ poverty_metrics() }}
    FROM {{ ref('stg_pff__acs') }}
    WHERE geography = 'nta'
    GROUP BY geoid
)

SELECT
    pff.*,
    families_with_children.* EXCLUDE (nta2020)
FROM pff
LEFT JOIN families_with_children ON pff.nta2020 = families_with_children.nta2020

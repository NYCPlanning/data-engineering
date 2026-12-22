WITH families_with_children AS (
    SELECT
        families.boroct2020,
        sum(families.families) AS families_with_children_acs,
        -- each bracket counts for the share of it under the threshold, assuming incomes are spread evenly across it.
        -- The top bracket has no upper bound, so none of it is counted. The CASE is needed: DuckDB's least() and
        -- greatest() skip nulls, so they'd count all of it.
        sum(
            families.families * CASE
                WHEN families.income_high IS NULL THEN 0
                ELSE greatest(0, least(1, (tcol.median_cost - families.income_low) / (families.income_high - families.income_low)))
            END
        ) AS families_with_children_below_tcol_median_cost_acs,
        any_value(tcol.median_cost) AS tcol_families_with_children_threshold
    FROM {{ ref('stg_acs__family_income_by_children') }} AS families
    -- a tract's first digit is its borough code
    LEFT JOIN {{ ref('int_borough_spine') }} AS borough ON left(families.boroct2020, 1)::integer = borough.boro_code
    LEFT JOIN {{ ref('stg_tcol__borough_family_costs') }} AS tcol ON borough.boro_name = tcol.borough
    WHERE families.has_own_children
    GROUP BY families.boroct2020
),

pff AS (
    SELECT
        geoid AS boroct2020,
        {{ household_income_metrics() }},
        {{ poverty_metrics() }}
    FROM {{ ref('stg_pff__acs') }}
    WHERE geography = 'census_tract'
    GROUP BY geoid
)

SELECT
    pff.*,
    families_with_children.* EXCLUDE (boroct2020)
FROM pff
LEFT JOIN families_with_children ON pff.boroct2020 = families_with_children.boroct2020

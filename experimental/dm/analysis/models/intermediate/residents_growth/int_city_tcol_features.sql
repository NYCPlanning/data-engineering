-- The TCOL report's citywide rates, and costs and resources for families with children. Those come from Table 3,
-- since Figure 7 has boroughs only.
{%- set races = {'Hispanic': 'hispanic', 'Black': 'black', 'Asian/PI': 'asian_pi', 'White': 'white'} %}
WITH rates AS (
    SELECT
        rates.pct_not_meeting AS tcol_pct_not_meeting,
        rates.pct_adults_no_children_not_meeting AS tcol_pct_adults_no_children_not_meeting,
        rates.pct_families_with_children_not_meeting AS tcol_pct_families_with_children_not_meeting,
        rates.avg_resource_gap AS tcol_avg_resource_gap,
    {%- for race, column in races.items() %}
        max(race.pct_not_meeting) FILTER (WHERE race.race_ethnicity = '{{ race }}') AS tcol_pct_not_meeting_{{ column }},
    {%- endfor %}
        non_market.pct_not_meeting_market_resources_only AS tcol_pct_not_meeting_market_resources_only
    FROM {{ ref('stg_tcol__borough_rates') }} AS rates
    LEFT JOIN {{ ref('stg_tcol__borough_race_rates') }} AS race ON rates.borough = race.borough
    LEFT JOIN {{ ref('stg_tcol__borough_non_market_rates') }} AS non_market ON rates.borough = non_market.borough
    WHERE rates.borough = 'NYC Overall'
    GROUP BY ALL
),

families_with_children AS (
    SELECT
        max(median_amount) FILTER (WHERE component = 'Total Cost') AS tcol_families_with_children_median_cost,
        max(median_amount) FILTER (WHERE component = 'Total Resources') AS tcol_families_with_children_median_resources
    FROM {{ ref('stg_tcol__budget_components') }}
    WHERE broad_family_type = 'Adults under 65, with children'
)

SELECT
    rates.*,
    families_with_children.*
FROM rates
CROSS JOIN families_with_children

-- lift_supplemented plus each bbl's PLUTO lot geometry, for the gdb export. Kept separate
-- so lift_supplemented.csv doesn't carry a geometry column.
-- Unlike lift_supplemented, this model isn't held to DCAS's field spec: columns are
-- retyped so map tools (CARTO Builder) can filter and style on them. Flags become booleans,
-- with NULL as "no" per the data dictionary's Y/NULL spec (lur_underwater's entry lists
-- wetland types instead, but the data only has 'Y'). Dollar text like ' $(80,200,000)'
-- becomes numeric for the columns the dictionary types as numbers. cp_remediation stays
-- text: the dictionary describes it as a short description, and it holds values like
-- 'Requested' alongside dollar amounts.
{%- set dollar_columns = ['rlv_amount', 'siteprep_costs'] %}
{#- Y/NULL flags, with the label each gets in dcas_flags. #}
{%- set yn_flags = {
    'lur_underwater': 'Underwater',
    'lur_waterfront': 'Waterfront',
    'lur_urbanrenewalsite': 'Urban renewal site',
    'lur_sliverlot': 'Sliver lot',
    'no_street_frontage': 'No street frontage',
    'lur_accessway': 'Accessway',
    'lur_cemetery': 'Cemetery',
    'lur_commonopenspace': 'Common open space',
    'lur_bedofstreet': 'Bed of street',
} %}
{#- Public Sites categories typed by hand, so the same value arrives in several spellings
    ('New Construction ', 'Co-location' vs 'Co-Location'). Each is collapsed to its most
    common spelling so map widgets don't split one category into several bars. #}
{%- set category_columns = ['redev_strategy', 'redev_priority'] %}
{%- set priority = 'redev_priority_spellings.canonical' %}
{#- Label for a LIFT-only category with no value. #}
{%- set not_set = "CASE WHEN lift.zzz_lift_data_zzz IS NOT NULL THEN 'Not set' ELSE 'Not a LIFT site' END" %}
{%- set horizon %}
CASE REGEXP_EXTRACT(LOWER({{ priority }}), '^(near|medium|long)-term', 1)
            WHEN 'near' THEN 'Near-Term'
            WHEN 'medium' THEN 'Medium-Term'
            WHEN 'long' THEN 'Long-Term'
        END
{%- endset %}
{%- set quarter %}
CASE WHEN REGEXP_FULL_MATCH({{ priority }}, 'Q[1-4] \d{4}') THEN {{ priority }} END
{%- endset %}
{%- set status %}
CASE
        WHEN REGEXP_FULL_MATCH({{ priority }}, 'Q[1-4] \d{4}') THEN NULL
        WHEN REGEXP_MATCHES(LOWER({{ priority }}), '^(near|medium|long)-term') THEN NULL
        WHEN {{ priority }} = 'TDRs' THEN NULL
        ELSE {{ priority }}
    END
{%- endset %}
{#- Each column the map shows gets a <column>_label twin: text, never null, and saying why a
    value is missing. The map displays the labels, and the raw columns keep their nulls and
    types for querying. ahft_label counts a lot in a district AHFT doesn't rank (a joint
    interest area) as Non-AHFT, since it can't be in the bottom 12. #}
{%- set labels = {
    'is_lift_site': "CASE WHEN lift.zzz_lift_data_zzz IS NOT NULL THEN 'LIFT site' ELSE 'Not a LIFT site' END",
    'ahft': "CASE WHEN lift.cd IS NULL THEN 'No community district' WHEN ahft_districts.borocd IS NOT NULL AND lift.ahft = 'Y' THEN 'AHFT district' ELSE 'Non-AHFT district' END",
    'community_district': "COALESCE(districts.community_district, 'No community district')",
    'council': "COALESCE(CAST(lift.council AS VARCHAR), 'No council district')",
    'juris': "COALESCE(lift.juris, 'None listed')",
    'primary_uses_text': "COALESCE(lift.primary_uses_text, 'None listed')",
    'primary_use_categories': "COALESCE(use_categories.primary_use_categories, 'None listed')",
    'primary_use_category': "CASE WHEN use_categories.primary_use_categories LIKE '%;%' THEN 'Multiple uses' ELSE COALESCE(use_categories.primary_use_categories, 'None listed') END",
    'redev_strategy': "COALESCE(redev_strategy_spellings.canonical, " ~ not_set ~ ")",
    'redev_horizon': "COALESCE(" ~ horizon ~ ", " ~ not_set ~ ")",
    'redev_target_quarter': "COALESCE(" ~ quarter ~ ", " ~ not_set ~ ")",
    'redev_status': "COALESCE(" ~ status ~ ", " ~ not_set ~ ")",
    'laa': "CASE WHEN pluto.geom IS NULL THEN 'No lot geometry' WHEN lift.laa = 'Y' THEN 'Yes' ELSE 'No' END",
    'pfirm15_flag': "CASE WHEN lift.pluto_bbl IS NULL THEN 'No PLUTO match' WHEN lift.pfirm15_flag = 1 THEN 'Yes' ELSE 'No' END",
    'parcel_name': "COALESCE(lift.parcel_name, '')",
    'parcel_address': "COALESCE(lift.parcel_address, 'None listed')",
    'dcas_flags': "COALESCE(dcas_flags, 'No flags')",
} %}
{%- set squish = "REGEXP_REPLACE(TRIM({}), '\\s+', ' ', 'g')" %}
WITH lift AS (
    SELECT * FROM {{ ref('lift_supplemented') }}
),

pluto AS (
    SELECT bbl, geom FROM {{ ref('stg__pluto') }}
),

ahft_districts AS (
    SELECT borocd FROM {{ ref('stg__dcp_housing_ahft') }}
),

tracts AS (
    SELECT boroct2020, cdta2020, cdtaname FROM {{ ref('stg__ct2020') }}
),

districts AS (
    SELECT borocd, community_district FROM {{ ref('stg__dcp_cdboundaries') }}
),

use_categories AS (
    SELECT bbl, primary_use_categories FROM {{ ref('int__lift_use_categories') }}
),
{% for col in category_columns %}
{{ col }}_spellings AS (
    SELECT
        LOWER(spelling) AS spelling_key,
        FIRST(spelling ORDER BY n DESC, spelling) AS canonical
    FROM (
        SELECT {{ squish.format(col) }} AS spelling, COUNT(*) AS n
        FROM lift
        WHERE {{ col }} IS NOT NULL
        GROUP BY 1
    )
    GROUP BY 1
){{ "," if not loop.last }}
{% endfor %}

SELECT
    lift.* REPLACE (
        CAST(lift.cd AS VARCHAR) AS cd,
        CAST(lift.council AS VARCHAR) AS council,
        TRY_CAST(lift.unitpotential AS INTEGER) AS unitpotential,
        {%- for col in dollar_columns %}
        TRY_CAST(
            REPLACE(REPLACE(REPLACE(REPLACE(TRIM(lift.{{ col }}), '$', ''), ',', ''), '(', '-'), ')', '')
            AS DOUBLE
        ) AS {{ col }},
        {%- endfor %}
        {%- for flag in yn_flags %}
        COALESCE(lift.{{ flag }} = 'Y', FALSE) AS {{ flag }},
        {%- endfor %}
        -- Both depend on a PLUTO match, so a bbl without one is unknown, not "no".
        -- pfirm15_flag comes from DCAS's PLUTO block, laa from our join to PLUTO geometry.
        CASE WHEN lift.pluto_bbl IS NOT NULL THEN COALESCE(lift.pfirm15_flag = 1, FALSE) END AS pfirm15_flag,
        CASE WHEN pluto.geom IS NOT NULL THEN COALESCE(lift.laa = 'Y', FALSE) END AS laa,
        -- AHFT only ranks the 59 community districts, so a lot outside them is unranked, not "no".
        CASE WHEN ahft_districts.borocd IS NOT NULL THEN COALESCE(lift.ahft = 'Y', FALSE) END AS ahft,
        {%- for col in category_columns %}
        {{ col }}_spellings.canonical AS {{ col }}{{ "," if not loop.last }}
        {%- endfor %}
    ),
    CASE lift.boro
        WHEN 1 THEN 'Manhattan'
        WHEN 2 THEN 'Bronx'
        WHEN 3 THEN 'Brooklyn'
        WHEN 4 THEN 'Queens'
        WHEN 5 THEN 'Staten Island'
    END AS borough,
    -- For a map lot area slider: lots run up to 214M sq ft (JFK), which makes a full-extent
    -- slider too coarse, so the top value stands in for every larger lot. Not LEAST, which
    -- skips nulls and would cap a lot with no area at the top.
    CASE WHEN lift.lotarea > 150000 THEN 150000 ELSE lift.lotarea END AS lotarea_capped,
    -- zzz_lift_data_zzz holds the Public Sites site name (see README Limitations).
    lift.zzz_lift_data_zzz IS NOT NULL AS is_lift_site,
    lift.zzz_lift_data_zzz AS site_name,
    -- redev_priority mixes target quarters, time horizons, and statuses (LIFT-02), so each
    -- kind gets its own column. "TDRs" only repeats the "Landmark TDR opportunity" strategy,
    -- so it stays in redev_priority alone.
    CASE WHEN REGEXP_FULL_MATCH({{ priority }}, 'Q[1-4] \d{4}')
        THEN MAKE_DATE(
            CAST(RIGHT({{ priority }}, 4) AS INTEGER),
            CAST(SUBSTRING({{ priority }}, 2, 1) AS INTEGER) * 3 - 2,
            1
        )
    END AS redev_target_quarter,
    {{ horizon }} AS redev_horizon,
    {{ status }} AS redev_status,
    districts.community_district,
    use_categories.primary_use_categories,
    tracts.cdta2020,
    tracts.cdtaname,
    -- One readable list of the flags a lot carries, for popups; null when it has none.
    NULLIF(CONCAT_WS(', ',
        {%- for flag, label in yn_flags.items() %}
        CASE WHEN lift.{{ flag }} = 'Y' THEN '{{ label }}' END{{ "," if not loop.last }}
        {%- endfor %}
    ), '') AS dcas_flags,
    -- IPIS agency use records: one 'O' (owned by the City) or 'L' (leased by the City) code
    -- per agency in agencys, so a lot can be both.
    CASE
        WHEN lift.ownedleased IS NULL THEN 'No agency use record'
        WHEN lift.ownedleased LIKE '%O%' AND lift.ownedleased LIKE '%L%' THEN 'Owned and leased'
        WHEN lift.ownedleased LIKE '%L%' THEN 'Leased'
        WHEN lift.ownedleased LIKE '%O%' THEN 'Owned'
    END AS owned_leased,
    ARRAY_TO_STRING(LIST_TRANSFORM(
        RANGE(1, LEN(STRING_SPLIT(lift.agencys, ',')) + 1),
        i -> TRIM(STRING_SPLIT(lift.agencys, ',')[i]) || ': '
            || CASE TRIM(STRING_SPLIT(lift.ownedleased, ',')[i]) WHEN 'O' THEN 'owned' WHEN 'L' THEN 'leased' END
    ), ', ') AS agency_owned_leased,
    {%- for col, label in labels.items() %}
    {{ label }} AS {{ col }}_label,
    {%- endfor %}
    pluto.geom
FROM lift
LEFT JOIN pluto ON lift.bbl = pluto.bbl
LEFT JOIN ahft_districts ON lift.cd = ahft_districts.borocd
LEFT JOIN tracts ON lift.boroct2020 = tracts.boroct2020
LEFT JOIN districts ON lift.cd = districts.borocd
LEFT JOIN use_categories ON lift.bbl = use_categories.bbl
{%- for col in category_columns %}
LEFT JOIN {{ col }}_spellings ON LOWER({{ squish.format('lift.' ~ col) }}) = {{ col }}_spellings.spelling_key
{%- endfor %}

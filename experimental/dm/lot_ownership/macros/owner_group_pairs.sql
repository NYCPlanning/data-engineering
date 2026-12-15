{#- pairs of White Plains Road lots in the same owner group or the same site, and whether they're linked -#}
{% macro owner_group_pairs() -%}
WITH known AS (
    SELECT * FROM {{ ref('white_plains_road_owner_groups') }} WHERE owner_group IS NOT NULL
),

pair AS (
    SELECT
        a.bbl AS bbl_a,
        b.bbl AS bbl_b,
        a.owner_group AS owner_group_a,
        b.owner_group AS owner_group_b,
        a.owner_group = b.owner_group AS is_same_owner_group
    FROM known AS a
    INNER JOIN known AS b ON a.bbl < b.bbl AND (a.owner_group = b.owner_group OR a.merger_id = b.merger_id)
)

SELECT
    pair.*,
    linked.bbl_a IS NOT NULL AS is_linked
FROM pair
LEFT JOIN {{ ref('dim_lot_pair') }} AS linked USING (bbl_a, bbl_b)
{%- endmacro %}

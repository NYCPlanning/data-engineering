{{ config(tags=['after_geocode']) }}
-- noqa: disable=all
/*
COLP with the hand-made fixes in seeds/modifications.csv applied.
Replaces the apply_correction stored procedure (sql/_procedures.sql), which UPDATEd _colp in place.
Same rules as the procedure:
  - a fix can name any COLP column (macros/colp_correctable_columns.sql); a fix naming a
    column COLP doesn't have fails the build (tests/modifications_field_is_a_colp_column.sql)
  - a fix WITH a uid changes the record with that uid
    (uid is still empty at this point in the build, so today none of these match)
  - a fix WITHOUT a uid changes every record whose column, as text, equals old_value
  - new_value is cast to the column's type, and a changed record gets DCPEDITED = 'Y'
The procedure applied fixes one at a time; here they're applied all at once, with one join
per column. That gives the same result as long as no two fixes share an old_value and no
fix's new_value is another fix's old_value (checked Dec 2026: true for every fix in the file).
*/
{%- set all_columns = adapter.get_columns_in_relation(ref('int__colp')) if execute else [] %}
{%- set correctable_names = colp_correctable_columns() | map(attribute='name') | list %}

WITH colp AS (
    SELECT * FROM {{ ref('int__colp') }}
),

mods AS (
    SELECT * FROM {{ ref('modifications') }}
)

{%- if not all_columns %}

SELECT * FROM colp
{%- else %}

SELECT
{%- for col in all_columns %}
    {%- if col.name in correctable_names %}
    CASE
        WHEN "m_{{ col.name }}".field IS NOT NULL THEN cast("m_{{ col.name }}".new_value AS {{ col.data_type }})
        ELSE c."{{ col.name }}"
    END AS "{{ col.name }}"
    {%- elif col.name == 'DCPEDITED' %}
    CASE
        WHEN coalesce({% for name in correctable_names %}"m_{{ name }}".field{{ ", " if not loop.last }}{% endfor %}) IS NOT NULL THEN 'Y'
        ELSE c."DCPEDITED"
    END AS "DCPEDITED"
    {%- else %}
    c."{{ col.name }}"
    {%- endif %}{{ "," if not loop.last }}
{%- endfor %}
FROM colp AS c
{%- for name in correctable_names %}
LEFT JOIN mods AS "m_{{ name }}"
    ON
        "m_{{ name }}".field = '{{ name }}'
        AND (
            ("m_{{ name }}".uid IS NULL AND c."{{ name }}"::text = "m_{{ name }}".old_value)
            OR ("m_{{ name }}".uid IS NOT NULL AND c.uid = "m_{{ name }}".uid)
        )
{%- endfor %}
{%- endif %}

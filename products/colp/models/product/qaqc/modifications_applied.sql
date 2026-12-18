{{ config(tags=['after_geocode']) }}
-- noqa: disable=all
-- The fixes in seeds/modifications.csv that matched at least one COLP record.
-- Replaces the modifications_applied table filled by the old apply_correction procedure.
{%- set correctable = colp_correctable_columns() %}

SELECT
    m.uid,
    m.field,
    m.old_value,
    m.new_value
FROM {{ ref('modifications') }} AS m
WHERE EXISTS (
    SELECT 1
    FROM {{ ref('int__colp') }} AS c
    WHERE
        (m.uid IS NOT NULL AND c.uid = m.uid)
        OR (
            m.uid IS NULL
            AND (
                FALSE
                {%- for col in correctable %}
                OR (m.field = '{{ col.name }}' AND c."{{ col.name }}"::text = m.old_value)
                {%- endfor %}
            )
        )
)

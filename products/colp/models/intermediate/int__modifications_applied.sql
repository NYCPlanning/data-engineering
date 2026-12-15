{{ config(tags=['after_geocode']) }}
-- The fixes in seeds/modifications.csv that matched at least one COLP record.
-- Replaces the modifications_applied table filled by the old apply_correction procedure.

{% set fields = ['SNAME', 'PARCELNAME', 'AGREEMENT'] %}

SELECT m.uid, m.field, m.old_value, m.new_value
FROM {{ ref('modifications') }} AS m
WHERE
{% for f in fields %}
    {% if not loop.first %}OR {% endif %}(
        m.field = '{{ f }}'
        AND EXISTS (
            SELECT 1 FROM {{ ref('int__colp') }} AS c
            WHERE (m.uid IS NULL AND c."{{ f }}" = m.old_value)
                OR (m.uid IS NOT NULL AND c.uid = m.uid)
        )
    )
{% endfor %}

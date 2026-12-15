{{ config(tags=['after_geocode']) }}
-- The fixes in seeds/modifications.csv that matched no COLP record.
-- Replaces the modifications_not_applied table filled by the old apply_correction procedure.

{% set fields = ['SNAME', 'PARCELNAME', 'AGREEMENT'] %}

SELECT m.uid, m.field, m.old_value, m.new_value
FROM {{ ref('modifications') }} AS m
WHERE m.field IN ({% for f in fields %}'{{ f }}'{% if not loop.last %}, {% endif %}{% endfor %})
EXCEPT ALL
SELECT * FROM {{ ref('int__modifications_applied') }}

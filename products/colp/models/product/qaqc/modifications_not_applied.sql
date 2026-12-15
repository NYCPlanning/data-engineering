{{ config(tags=['after_geocode']) }}
-- The fixes in seeds/modifications.csv that matched no COLP record.
-- Replaces the modifications_not_applied table filled by the old apply_correction procedure.

SELECT
    m.uid,
    m.field,
    m.old_value,
    m.new_value
FROM {{ ref('modifications') }} AS m
WHERE m.field IN ('SNAME', 'PARCELNAME', 'AGREEMENT')
EXCEPT ALL
SELECT
    a.uid,
    a.field,
    a.old_value,
    a.new_value
FROM {{ ref('modifications_applied') }} AS a

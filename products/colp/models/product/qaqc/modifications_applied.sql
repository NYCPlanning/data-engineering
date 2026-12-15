{{ config(tags=['after_geocode']) }}
-- The fixes in seeds/modifications.csv that matched at least one COLP record.
-- Replaces the modifications_applied table filled by the old apply_correction procedure.

SELECT
    m.uid,
    m.field,
    m.old_value,
    m.new_value
FROM {{ ref('modifications') }} AS m
WHERE
    m.field IN ('SNAME', 'PARCELNAME', 'AGREEMENT')
    AND EXISTS (
        SELECT 1
        FROM {{ ref('int__colp') }} AS c
        WHERE
            (m.uid IS NOT NULL AND c.uid = m.uid)
            OR (
                m.uid IS NULL
                AND (
                    (m.field = 'SNAME' AND c."SNAME" = m.old_value)
                    OR (m.field = 'PARCELNAME' AND c."PARCELNAME" = m.old_value)
                    OR (m.field = 'AGREEMENT' AND c."AGREEMENT" = m.old_value)
                )
            )
    )

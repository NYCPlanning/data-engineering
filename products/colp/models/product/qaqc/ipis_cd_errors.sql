{{ config(tags=['after_geocode']) }}
-- Create QAQC table of mismatch between IPIS community district and PLUTO
-- Was part of sql/colp_qaqc.sql.

SELECT
    a.uid,
    a."BBL",
    a."CD" AS pluto_cd,
    b.cd AS dcas_cd,
    a."HNUM",
    a."SNAME",
    a."PARCELNAME"
FROM {{ ref('int__colp_with_uid') }} AS a
INNER JOIN {{ ref('stg__dcas_ipis') }} AS b
    ON a.natural_key = b.natural_key
WHERE
    a."CD" <> cast(b.cd AS smallint)
    OR (a."CD" IS NULL AND b.cd IS NOT NULL)
    OR (a."CD" IS NOT NULL AND b.cd IS NULL)

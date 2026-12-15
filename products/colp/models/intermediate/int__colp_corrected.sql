{{ config(tags=['after_geocode']) }}
/*
COLP with the hand-made fixes in seeds/modifications.csv applied.
Replaces the apply_correction stored procedure (sql/_procedures.sql), which UPDATEd _colp in place.
Same rules as the procedure:
  - a fix WITH a uid changes the record with that uid
    (uid is still empty at this point in the build, so today none of these match)
  - a fix WITHOUT a uid changes every record whose column equals old_value
  - a changed record gets DCPEDITED = 'Y'
The procedure applied fixes one at a time; here they're applied all at once, with one join
per column. That gives the same result as long as no two fixes share an old_value and no
fix's new_value is another fix's old_value (checked Dec 2026: true for every fix in the file).
*/

WITH colp AS (
    SELECT * FROM {{ ref('int__colp') }}
),

mods AS (
    SELECT * FROM {{ ref('modifications') }}
)

SELECT
    c.uid,
    c.natural_key,
    c.geo_bbl,
    c."BOROUGH",
    c."BLOCK",
    c."LOT",
    c."BBL",
    c."MAPBBL",
    c."CD",
    c."HNUM",
    CASE
        WHEN m_sname.field IS NOT NULL THEN cast(m_sname.new_value AS varchar(40))
        ELSE c."SNAME"
    END AS "SNAME",
    CASE
        WHEN m_parcelname.field IS NOT NULL THEN m_parcelname.new_value
        ELSE c."PARCELNAME"
    END AS "PARCELNAME",
    c."AGENCY",
    c."USECODE",
    c."USETYPE",
    c."OWNERSHIP",
    c."CATEGORY",
    c."EXPANDCAT",
    c."EXCATDESC",
    c."LEASED",
    c."FINALCOM",
    CASE
        WHEN m_agreement.field IS NOT NULL THEN cast(m_agreement.new_value AS varchar(2))
        ELSE c."AGREEMENT"
    END AS "AGREEMENT",
    c."XCOORD",
    c."YCOORD",
    c."LATITUDE",
    c."LONGITUDE",
    CASE
        WHEN coalesce(m_sname.field, m_parcelname.field, m_agreement.field) IS NOT NULL THEN 'Y'
        ELSE c."DCPEDITED"
    END AS "DCPEDITED",
    c."GEOM"
FROM colp AS c
LEFT JOIN mods AS m_sname
    ON
        m_sname.field = 'SNAME'
        AND (
            (m_sname.uid IS NULL AND c."SNAME" = m_sname.old_value)
            OR (m_sname.uid IS NOT NULL AND c.uid = m_sname.uid)
        )
LEFT JOIN mods AS m_parcelname
    ON
        m_parcelname.field = 'PARCELNAME'
        AND (
            (m_parcelname.uid IS NULL AND c."PARCELNAME" = m_parcelname.old_value)
            OR (m_parcelname.uid IS NOT NULL AND c.uid = m_parcelname.uid)
        )
LEFT JOIN mods AS m_agreement
    ON
        m_agreement.field = 'AGREEMENT'
        AND (
            (m_agreement.uid IS NULL AND c."AGREEMENT" = m_agreement.old_value)
            OR (m_agreement.uid IS NOT NULL AND c.uid = m_agreement.uid)
        )

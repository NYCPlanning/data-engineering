{{ config(tags=['after_geocode']) }}
/*
COLP with the hand-made fixes in seeds/modifications.csv applied.
Replaces the apply_correction stored procedure (sql/_procedures.sql), which UPDATEd _colp in place.
Same rules as the procedure:
  - a fix WITH a uid changes the record with that uid
    (uid is still empty at this point in the build, so today none of these match)
  - a fix WITHOUT a uid changes every record whose column equals old_value
  - a changed record gets DCPEDITED = 'Y'
The procedure applied fixes one at a time; here they're applied all at once. That gives the same
result as long as no two fixes share an old_value and no fix's new_value is another fix's
old_value (checked Dec 2026: true for every fix in the file).
*/

{% set fields = ['SNAME', 'PARCELNAME', 'AGREEMENT'] %}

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
    CASE WHEN m_sname.field IS NOT NULL
        THEN cast(m_sname.new_value AS varchar(40)) ELSE c."SNAME" END AS "SNAME",
    CASE WHEN m_parcelname.field IS NOT NULL
        THEN m_parcelname.new_value ELSE c."PARCELNAME" END AS "PARCELNAME",
    c."AGENCY",
    c."USECODE",
    c."USETYPE",
    c."OWNERSHIP",
    c."CATEGORY",
    c."EXPANDCAT",
    c."EXCATDESC",
    c."LEASED",
    c."FINALCOM",
    CASE WHEN m_agreement.field IS NOT NULL
        THEN cast(m_agreement.new_value AS varchar(2)) ELSE c."AGREEMENT" END AS "AGREEMENT",
    c."XCOORD",
    c."YCOORD",
    c."LATITUDE",
    c."LONGITUDE",
    CASE WHEN coalesce(m_sname.field, m_parcelname.field, m_agreement.field) IS NOT NULL
        THEN 'Y' ELSE c."DCPEDITED" END AS "DCPEDITED",
    c."GEOM"
FROM colp AS c
{% for f in fields %}
LEFT JOIN mods AS m_{{ f | lower }}
    ON m_{{ f | lower }}.field = '{{ f }}'
    AND (
        (m_{{ f | lower }}.uid IS NULL AND m_{{ f | lower }}.old_value = c."{{ f }}")
        OR (m_{{ f | lower }}.uid IS NOT NULL AND m_{{ f | lower }}.uid = c.uid)
    )
{% endfor %}

{{ config(tags=['after_geocode']) }}
-- Was part of sql/geo_qaqc.sql.

SELECT
    a.*,
    b.uid,
    b."HNUM" AS display_hnum,
    b."AGENCY",
    b."PARCELNAME",
    b."USECODE",
    b."USETYPE",
    b."OWNERSHIP",
    b."CATEGORY",
    b."EXPANDCAT",
    b."EXCATDESC",
    b."LEASED",
    b."FINALCOM",
    b."AGREEMENT"
FROM {{ source('recipe_sources', 'geo_qaqc') }} AS a
INNER JOIN {{ ref('int__colp_with_uid') }} AS b
    ON a.natural_key = b.natural_key

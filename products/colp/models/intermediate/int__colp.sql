{{ config(tags=['after_geocode'], materialized='table') }}
-- COLP before corrections: final column names, types and order.

SELECT
    cast(NULL AS text) AS uid, -- set in int__colp_with_uid, after corrections
    c.*
FROM (
    SELECT DISTINCT
        natural_key,
        cast(geo_bbl AS numeric(19, 8)) AS geo_bbl,
        cast(borough AS varchar(2)) AS "BOROUGH",
        cast(trim(block) AS numeric(10, 0)) AS "BLOCK",
        cast(lot AS smallint) AS "LOT",
        cast(bbl AS numeric(19, 8)) AS "BBL",
        cast(mapbbl AS numeric(19, 8)) AS "MAPBBL",
        cast(cd AS smallint) AS "CD",
        cast(hnum AS varchar(20)) AS "HNUM",
        cast(sname AS varchar(40)) AS "SNAME",
        parcelname AS "PARCELNAME",
        cast(agency AS varchar(20)) AS "AGENCY",
        cast(usecode AS varchar(4)) AS "USECODE",
        usetype AS "USETYPE",
        cast(ownership AS varchar(2)) AS "OWNERSHIP",
        cast(category AS smallint) AS "CATEGORY",
        cast(expandcat AS smallint) AS "EXPANDCAT",
        excatdesc AS "EXCATDESC",
        cast(leased AS varchar(2)) AS "LEASED",
        cast(finalcom AS varchar(2)) AS "FINALCOM",
        cast(agreement AS varchar(2)) AS "AGREEMENT",
        cast(round(cast(xcoord AS numeric)) AS numeric(10, 0)) AS "XCOORD",
        cast(round(cast(ycoord AS numeric)) AS numeric(10, 0)) AS "YCOORD",
        cast(latitude AS numeric(19, 7)) AS "LATITUDE",
        cast(longitude AS numeric(19, 7)) AS "LONGITUDE",
        NULL AS "DCPEDITED",
        st_transform(geom, 2263) AS "GEOM"
    FROM {{ ref('int__colp_categorized') }}
) AS c

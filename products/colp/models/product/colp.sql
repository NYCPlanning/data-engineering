{{ config(tags=['after_geocode']) }}
-- The published COLP table: every record (except owner R), final column names and order.
-- Records with no location are kept with empty XCOORD/YCOORD and no geometry;
-- they are listed in the ipis_unmapped QAQC table.
-- Replaces sql/export_colp.sql.

SELECT
    -- TODO: also export natural_key as a stable public ID (e.g. product_id)
    -- once the name is agreed. Not exported yet on purpose.
    uid::varchar(32) AS uid,
    "BOROUGH",
    "BLOCK",
    "LOT",
    "BBL",
    "MAPBBL",
    "CD",
    "HNUM",
    "SNAME",
    (CASE
        WHEN "HNUM" IS NOT NULL AND "SNAME" <> ''
            THEN CONCAT("HNUM", ' ', "SNAME")
        ELSE "SNAME"
    END) AS "ADDRESS",
    "PARCELNAME",
    "AGENCY",
    "USECODE",
    "USETYPE",
    "OWNERSHIP",
    "CATEGORY",
    "EXPANDCAT",
    "EXCATDESC",
    "LEASED",
    "FINALCOM",
    "AGREEMENT",
    "XCOORD",
    "YCOORD",
    "LATITUDE",
    "LONGITUDE",
    "DCPEDITED",
    "GEOM"
FROM {{ ref('int__colp_with_uid') }}

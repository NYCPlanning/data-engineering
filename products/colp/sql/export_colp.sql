DROP TABLE IF EXISTS colp;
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
INTO colp
-- Records with no location are kept (no geom, XCOORD/YCOORD empty).
-- They are listed in the ipis_unmapped QAQC table.
FROM _colp;

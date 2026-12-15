DROP TABLE IF EXISTS ipis_colp_georesults;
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
INTO ipis_colp_georesults
FROM geo_qaqc AS a
INNER JOIN int__colp_with_uid AS b
    ON a.natural_key = b.natural_key;

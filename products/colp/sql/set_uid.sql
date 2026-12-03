UPDATE _colp
SET uid = md5(cast(row(
    "BOROUGH", "BLOCK", "LOT", "BBL", "MAPBBL", "CD", "HNUM", "SNAME",
    (CASE
        WHEN "HNUM" IS NOT NULL AND "SNAME" <> ''
            THEN concat("HNUM", ' ', "SNAME")
        ELSE "SNAME"
    END),
    "PARCELNAME", "AGENCY", "USECODE", "USETYPE", "OWNERSHIP", "CATEGORY",
    "EXPANDCAT", "EXCATDESC", "LEASED", "FINALCOM", "AGREEMENT"
) AS text));

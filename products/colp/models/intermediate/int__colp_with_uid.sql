{{ config(tags=['after_geocode'], materialized='table') }}
/*
COLP after corrections, with uid filled in.
uid is an MD5 hash of the record's published attributes (not coordinates or geometry), so it
changes only when the record itself changes (#3048). ADDRESS is built the same way as in the
product table.
Replaces sql/set_uid.sql. The uniqueness checks from sql/check_uid_unique.sql are now
dbt tests on this model (see _intermediate.yml).
*/

SELECT
    md5(cast(row(
        "BOROUGH", "BLOCK", "LOT", "BBL", "MAPBBL", "CD", "HNUM", "SNAME",
        (CASE
            WHEN "HNUM" IS NOT NULL AND "SNAME" <> ''
                THEN concat("HNUM", ' ', "SNAME")
            ELSE "SNAME"
        END),
        "PARCELNAME", "AGENCY", "USECODE", "USETYPE", "OWNERSHIP", "CATEGORY",
        "EXPANDCAT", "EXCATDESC", "LEASED", "FINALCOM", "AGREEMENT"
    ) AS text)) AS uid,
    {{ dbt_utils.star(from=ref('int__colp_corrected'), except=['uid']) }}
FROM {{ ref('int__colp_corrected') }}

DROP TABLE IF EXISTS _omb_aims_buildings;
WITH geocoded AS (
    SELECT
        *,
        geo_1b_address::json -> 'result' AS address_result
    FROM omb_aims_buildings
),

addresses AS (
    SELECT
        *,
        (
            address_result ->> 'geo_grc' IN ('00', '01')
            AND address_result ->> 'geo_grc2' IN ('00', '01')
        ) AS address_geocoded
    FROM geocoded
)

SELECT
    addresses.uid,
    addresses.source,
    -- AIMS joins a name's two parts with "; "
    REPLACE(addresses.asset_name, '; ', ' ') AS facname,
    CASE
        WHEN addresses.address_geocoded THEN NULLIF(addresses.address_result ->> 'geo_house_number', '')
    END AS addressnum,
    CASE
        WHEN addresses.address_geocoded THEN NULLIF(addresses.address_result ->> 'geo_street_name', '')
    END AS streetname,
    CASE
        WHEN addresses.address_geocoded
            THEN UPPER(CONCAT(
                addresses.address_result ->> 'geo_house_number', ' ',
                addresses.address_result ->> 'geo_street_name'
            ))
        ELSE UPPER(addresses.address)
    END AS address,
    NULL AS city,
    addresses.address_zip AS zipcode,
    addresses.borough AS boro,
    NULL AS borocode,
    addresses.bin,
    addresses.bbl,
    classes.factype,
    classes.facsubgrp,
    agencies.opname,
    agencies.opabbrev,
    agencies.opabbrev AS overabbrev,
    NULL AS capacity,
    NULL AS captype,
    addresses.geom AS wkb_geometry,
    addresses.geo_1b,
    addresses.geo_bl,
    addresses.geo_bn
INTO _omb_aims_buildings
FROM addresses
LEFT JOIN aims_classes AS classes ON addresses.class_name = classes.class_name
LEFT JOIN aims_agencies AS agencies ON addresses.agency_name_aims = agencies.agency_name_aims;

CALL APPEND_TO_FACDB_BASE('_omb_aims_buildings');

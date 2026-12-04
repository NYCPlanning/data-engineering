DROP TABLE IF EXISTS _hra_facilities;
WITH geocoded AS (
    SELECT
        *,
        geo_1b_address::json -> 'result' AS address_result
    FROM hra_facilities
    -- Confidential sites are never published. _deduplication.sql uses them to drop
    -- other sources' records on their lots.
    WHERE NOT confidential::boolean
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
    uid,
    source,
    -- AIMS joins a name's two parts with "; "
    REPLACE(asset_name, '; ', ' ') AS facname,
    CASE
        WHEN address_geocoded THEN NULLIF(address_result ->> 'geo_house_number', '')
    END AS addressnum,
    CASE
        WHEN address_geocoded THEN NULLIF(address_result ->> 'geo_street_name', '')
    END AS streetname,
    CASE
        WHEN address_geocoded
            THEN UPPER(CONCAT(
                address_result ->> 'geo_house_number', ' ', address_result ->> 'geo_street_name'
            ))
        ELSE UPPER(address1)
    END AS address,
    NULL AS city,
    zip AS zipcode,
    borough AS boro,
    NULL AS borocode,
    bin,
    bbl,
    'Multi-Service Center' AS factype,
    'Community Centers and Community Programs' AS facsubgrp,
    'NYC Human Resources Administration' AS opname,
    'NYCHRA' AS opabbrev,
    'NYCHRA' AS overabbrev,
    NULL AS capacity,
    NULL AS captype,
    NULL AS wkb_geometry,
    geo_1b,
    geo_bl,
    geo_bn
INTO _hra_facilities
FROM addresses
WHERE class_name = 'NON-SHELTERS';

CALL APPEND_TO_FACDB_BASE('_hra_facilities');

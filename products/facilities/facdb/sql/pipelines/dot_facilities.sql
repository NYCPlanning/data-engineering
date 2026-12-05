DROP TABLE IF EXISTS _dot_facilities;
WITH geocoded AS (
    SELECT
        *,
        geo_1b_address::json -> 'result' AS address_result
    FROM dot_facilities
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
    addresses.site_name AS facname,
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
    addresses.zip_code AS zipcode,
    addresses.borough AS boro,
    NULL AS borocode,
    addresses.bin,
    addresses.bbl,
    addresses.site_type AS factype,
    CASE
        WHEN addresses.site_type IN ('Muster Yard', 'Mixed Use', 'Workshop') THEN 'Maintenance and Garages'
        WHEN addresses.site_type IN ('Public Parking Field', 'Public Parking Garage') THEN 'Parking Lots and Garages'
        WHEN addresses.site_type = 'Office Administration' THEN 'City Government Offices'
        WHEN addresses.site_type = 'Warehouse' THEN 'Storage'
        WHEN addresses.site_type = 'Asphalt Plant' THEN 'Material Supplies'
        WHEN addresses.site_type = 'Ferry Terminal' THEN 'Ports and Ferry Landings'
        WHEN addresses.site_type = 'Bridge House' THEN 'Other Transportation'
    END AS facsubgrp,
    'NYC Department of Transportation' AS opname,
    'NYCDOT' AS opabbrev,
    'NYCDOT' AS overabbrev,
    NULL AS capacity,
    NULL AS captype,
    -- Bridge houses have no BBL or street address, so they take the location DOT's
    -- bridge house list gives for the same site ID
    bridgehouses.geometry AS wkb_geometry,
    addresses.geo_1b,
    addresses.geo_bl,
    addresses.geo_bn
INTO _dot_facilities
FROM addresses
LEFT JOIN dot_bridgehouses AS bridgehouses
    ON
        addresses.site_type = 'Bridge House'
        AND addresses.servicenow_site_id = bridgehouses.siteid;

CALL APPEND_TO_FACDB_BASE('_dot_facilities');

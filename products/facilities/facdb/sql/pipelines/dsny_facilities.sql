DROP TABLE IF EXISTS _dsny_facilities;
WITH geocoded AS (
    SELECT
        *,
        geo_1b_address::json -> 'result' AS address_result
    FROM dsny_facilities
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
    facname,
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
        ELSE UPPER(address)
    END AS address,
    NULL AS city,
    zipcode,
    borough AS boro,
    NULL AS borocode,
    bin,
    bbl,
    facility_type AS factype,
    CASE
        WHEN facility_type = 'Vehicle Maintenance / Garage' THEN 'Maintenance and Garages'
        WHEN facility_type IN ('Salt Pile', 'Warehouse') THEN 'Storage'
        WHEN facility_type IN ('Administrative Space', 'Print Shop') THEN 'City Government Offices'
        WHEN facility_type = 'Equipment Parking' THEN 'City Agency Parking'
        WHEN
            facility_type IN (
                'Transfer Station',
                'Vehicle Maintenance / Garage / Transfer Station',
                'Roosevelt Island Automatic Vaccum Assisted Collection'
            )
            THEN 'Solid Waste Transfer and Carting'
    END AS facsubgrp,
    'NYC Department of Sanitation' AS opname,
    'NYCDSNY' AS opabbrev,
    'NYCDSNY' AS overabbrev,
    NULL AS capacity,
    NULL AS captype,
    NULL AS wkb_geometry,
    geo_1b,
    geo_bl,
    geo_bn
INTO _dsny_facilities
FROM addresses
-- Retaining walls are structures DSNY maintains, not facilities
WHERE facility_type <> 'Retaining Wall';

CALL APPEND_TO_FACDB_BASE('_dsny_facilities');

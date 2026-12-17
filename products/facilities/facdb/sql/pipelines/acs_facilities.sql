DROP TABLE IF EXISTS _acs_facilities;
WITH geocoded AS (
    SELECT
        *,
        geo_1b_address::json -> 'result' AS address_result
    FROM acs_facilities
),

addresses AS (
    SELECT
        *,
        CASE
            WHEN facility_name ~ 'NON SECURED DETENTION' THEN 'Non-Secure Detention Facility'
            WHEN
                facility_name ~ 'LIMITED SECURED PLACEMENT' OR building_use = 'LSP'
                THEN 'Limited Secure Placement Facility'
            WHEN facility_name ~ 'DETENTION' THEN 'Secure Detention Facility'
            WHEN facility_name ~ 'FAMILY COURT' THEN 'Family Court Office'
            WHEN building_use = 'HQ-Administrative Office' THEN 'Administrative Headquarters'
            WHEN building_use IN ('Administrative Field Office', 'Storage') THEN building_use
            ELSE 'Administrative Office'
        END AS factype,
        (
            address_result ->> 'geo_grc' IN ('00', '01')
            AND address_result ->> 'geo_grc2' IN ('00', '01')
        ) AS address_geocoded
    FROM geocoded
)

SELECT
    uid,
    source,
    COALESCE(facility_name, building_name, 'ACS ' || factype) AS facname,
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
        ELSE UPPER(street_address)
    END AS address,
    NULL AS city,
    zip AS zipcode,
    NULL AS boro,
    borough_code AS borocode,
    bin,
    bbl,
    factype,
    CASE
        WHEN
            factype IN (
                'Secure Detention Facility',
                'Non-Secure Detention Facility',
                'Limited Secure Placement Facility'
            )
            THEN 'Detention and Correctional'
        WHEN factype = 'Storage' THEN 'Storage'
        ELSE 'City Government Offices'
    END AS facsubgrp,
    'NYC Administration for Childrens Services' AS opname,
    'NYCACS' AS opabbrev,
    'NYCACS' AS overabbrev,
    NULL AS capacity,
    NULL AS captype,
    NULL AS wkb_geometry,
    geo_1b,
    geo_bl,
    geo_bn
INTO _acs_facilities
FROM addresses;

CALL APPEND_TO_FACDB_BASE('_acs_facilities');

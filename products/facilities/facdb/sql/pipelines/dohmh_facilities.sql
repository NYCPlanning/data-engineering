DROP TABLE IF EXISTS _dohmh_facilities;
WITH geocoded AS (
    SELECT
        *,
        geo_1b_address::json -> 'result' AS address_result
    FROM dohmh_facilities
),

addresses AS (
    SELECT
        *,
        -- AIMS classes mix facility types (clinics with labs, garages with warehouses)
        CASE
            WHEN class_name = 'CLINICS/LABS. CLASSROOMS' AND asset_name ~ 'LABORATORY' THEN 'Public Health Laboratory'
            WHEN class_name = 'CLINICS/LABS. CLASSROOMS' THEN 'Health Center'
            WHEN class_name IN ('ADMINISTRATIVE BUILDING', 'ADMINISTRATIVE BUILDINGS') THEN 'Administrative Office'
            WHEN class_name = 'OCME FACILITIES' THEN 'Medical Examiner Facility'
            WHEN class_name IN ('ANIMAL SHELTER', 'ANIMAL SHELTERS') THEN 'Animal Shelter'
            WHEN class_name = 'VEHICLE MAINT./STORAGE FACILITIES' AND asset_name ~ 'GARAGE' THEN 'Garage'
            WHEN class_name IN ('STORAGE FACILITY', 'VEHICLE MAINT./STORAGE FACILITIES') THEN 'Warehouse'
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
    factype,
    CASE
        WHEN factype = 'Health Center' THEN 'Hospitals and Clinics'
        WHEN factype IN ('Public Health Laboratory', 'Medical Examiner Facility') THEN 'Other Health Care'
        WHEN factype = 'Animal Shelter' THEN 'Other Public Safety'
        WHEN factype = 'Administrative Office' THEN 'City Government Offices'
        WHEN factype = 'Garage' THEN 'Maintenance and Garages'
        WHEN factype = 'Warehouse' THEN 'Storage'
    END AS facsubgrp,
    CASE
        WHEN factype = 'Animal Shelter' THEN 'Animal Care Centers of NYC'
        WHEN factype = 'Medical Examiner Facility' THEN 'NYC Office of the Medical Examiner'
        ELSE 'NYC Department of Health and Mental Hygiene'
    END AS opname,
    CASE
        WHEN factype = 'Animal Shelter' THEN 'Non-public'
        WHEN factype = 'Medical Examiner Facility' THEN 'NYCOCME'
        ELSE 'NYCDOHMH'
    END AS opabbrev,
    CASE WHEN factype = 'Medical Examiner Facility' THEN 'NYCOCME' ELSE 'NYCDOHMH' END AS overabbrev,
    NULL AS capacity,
    NULL AS captype,
    NULL AS wkb_geometry,
    geo_1b,
    geo_bl,
    geo_bn
INTO _dohmh_facilities
FROM addresses;

CALL APPEND_TO_FACDB_BASE('_dohmh_facilities');

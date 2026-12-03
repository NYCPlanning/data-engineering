DROP TABLE IF EXISTS _dohmh_childcare;
WITH _dohmh_childcare_tmp AS (
    SELECT
        uid,
        source,
        INITCAP(program_name) AS facname,
        parsed_hnum AS addressnum,
        parsed_sname AS streetname,
        address,
        NULL AS city,
        zipcode,
        borough AS boro,
        NULL AS borocode,
        bin,
        NULL AS bbl,
        (CASE
            WHEN facility_type = 'GCC' THEN 'Day Care'
            WHEN facility_type = 'SBCC' AND program_type = 'PRESCHOOL'
                THEN 'School Based Child Care - Preschool'
            WHEN facility_type = 'SBCC' AND program_type = 'INFANT TODDLER'
                THEN 'School Based Child Care - Infants/Toddlers'
            WHEN facility_type = 'SBCC'
                THEN 'School Based Child Care - Age Unspecified'
            ELSE CONCAT(facility_type, ' - ', program_type)
        END) AS factype,
        'Day Care' AS facsubgrp,
        INITCAP(program_name) AS opname,
        'Non-public' AS opabbrev,
        'NYCDOHMH' AS overabbrev,
        NULL AS capacity,
        NULL AS captype,
        NULL AS wkb_geometry,
        geo_1b,
        NULL AS geo_bl,
        geo_bn
    FROM dohmh_childcare
)
SELECT *
INTO _dohmh_childcare
FROM _dohmh_childcare_tmp
-- A center has one permit per age group. Keep one record for each center.
WHERE
    factype <> 'Day Care'
    OR uid IN (
        SELECT MIN(filtered.uid) AS min_uid
        FROM _dohmh_childcare_tmp AS filtered
        WHERE filtered.factype = 'Day Care'
        GROUP BY (filtered.opname, filtered.addressnum, filtered.streetname)
    );

CALL APPEND_TO_FACDB_BASE('_dohmh_childcare');

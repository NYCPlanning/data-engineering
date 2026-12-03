DROP TABLE IF EXISTS _nysocfs_childcare;

SELECT
    uid,
    source,
    INITCAP(facility_name) AS facname,
    street_number AS addressnum,
    street_name AS streetname,
    address,
    city,
    zip_code AS zipcode,
    county AS boro,
    NULL AS borocode,
    NULL AS bin,
    NULL AS bbl,
    (CASE
        WHEN program_type = 'GFDC' THEN 'Group Family Day Care'
        WHEN program_type = 'FDC' THEN 'Family Day Care'
    END) AS factype,
    'Day Care' AS facsubgrp,
    INITCAP(provider_name) AS opname,
    'Non-public' AS opabbrev,
    'NYSOCFS' AS overabbrev,
    NULL AS capacity,
    NULL AS captype,
    NULL AS wkb_geometry,
    geo_1b,
    NULL AS geo_bl,
    NULL AS geo_bn
INTO _nysocfs_childcare
FROM nysocfs_childcare;

CALL APPEND_TO_FACDB_BASE('_nysocfs_childcare');

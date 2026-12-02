DROP TABLE IF EXISTS _dsny_leafdrop;
SELECT
    uid,
    source,
    CONCAT(site_name, ' Leaf Drop-off Site') AS facname,
    parsed_hnum AS addressnum,
    parsed_sname AS streetname,
    address,
    NULL AS city,
    zipcode,
    borough AS boro,
    NULL AS borocode,
    bin,
    bbl,
    'Leaf' AS factype,
    'DSNY Drop-off Facility' AS facsubgrp,
    site_managed_by AS opname,
    (CASE
        WHEN NULLIF(TRIM(site_managed_by), '') IS NULL THEN NULL
        ELSE 'Non-public'
    END) AS opabbrev,
    'NYCDSNY' AS overabbrev,
    NULL AS capacity,
    NULL AS captype,
    geom AS wkb_geometry,
    geo_1b,
    geo_bl,
    geo_bn
INTO _dsny_leafdrop
FROM dsny_leafdrop;

CALL APPEND_TO_FACDB_BASE('_dsny_leafdrop');

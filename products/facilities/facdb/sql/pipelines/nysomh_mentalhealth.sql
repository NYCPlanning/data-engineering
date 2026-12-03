DROP TABLE IF EXISTS _nysomh_mentalhealth;
SELECT
    uid,
    source,
    program_name AS facname,
    parsed_hnum AS addressnum,
    parsed_sname AS streetname,
    program_address_1 AS address,
    program_city AS city,
    program_zip AS zipcode,
    program_county AS boro,
    NULL AS borocode,
    NULL AS bin,
    NULL AS bbl,
    program_category_description || ' Mental Health' AS factype,
    'Mental Health' AS facsubgrp,
    (CASE
        WHEN program_type_description LIKE '%State%' THEN 'NYS Office of Mental Health'
        WHEN
            sponsor_name LIKE '%Health and Hospitals Corporation%'
            OR agency_name LIKE 'NYC-HHC%'
            OR agency_name LIKE 'NYC Health + Hospitals%'
            THEN 'NYC Health and Hospitals Corporation'
        ELSE agency_name
    END) AS opname,
    'NYS Office of Mental Health' AS overagency,
    (CASE
        WHEN program_type_description LIKE '%State%' THEN 'NYSOMH'
        WHEN
            sponsor_name LIKE '%Health and Hospitals Corporation%'
            OR agency_name LIKE 'NYC-HHC%'
            OR agency_name LIKE 'NYC Health + Hospitals%'
            THEN 'NYCHHC'
        WHEN agency_name = 'New York City Children''s Center' THEN 'NYSOMH'
        WHEN agency_name = 'NYC Dept of Homeless Services' THEN 'NYCDHS'
        WHEN agency_name = 'NYC Department of Health and Mental Hygiene' THEN 'NYCDOHMH'
        WHEN agency_name = 'NYC Administration for Children''s Services' THEN 'NYCACS'
        ELSE 'Non-public'
    END) AS opabbrev,
    'NYSOMH' AS overabbrev,
    NULL AS capacity,
    NULL AS captype,
    geom AS wkb_geometry,
    geo_1b,
    NULL AS geo_bl,
    NULL AS geo_bn
INTO _nysomh_mentalhealth
FROM nysomh_mentalhealth;

CALL APPEND_TO_FACDB_BASE('_nysomh_mentalhealth');

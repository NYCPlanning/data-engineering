{{ config(tags=['after_geocode']) }}
-- Maps use types and works out CATEGORY, EXPANDCAT and EXCATDESC from the use code.
-- Was the usetype_mapped and categorized steps.

WITH usetype_mapped AS (
    SELECT
        a.natural_key,
        a.borough,
        a.block,
        a.lot,
        a.bbl,
        a.geo_bbl,
        a.mapbbl,
        a.hnum,
        a._sname,
        a._parcelname,
        a.parcelname,
        a.agency,
        a._usecode,
        -- Apply usetype mappings, keeping original if no mapping exists
        coalesce(b.cleaned, a._usetype) AS _usetype,
        a.ownership,
        a.leased,
        a.finalcom,
        a.agreement,
        a.xcoord,
        a.ycoord,
        a.latitude,
        a.longitude,
        a.geom,
        a.cd,
        a.sname
    FROM {{ ref('int__colp_enriched') }} AS a
    LEFT JOIN {{ ref('usetype_mappings') }} AS b
        ON a._usetype = b.source
)

SELECT
    a.*,
    -- In-use tenanted use codes should all be 1900. Length is in agreement field.
    (CASE
        WHEN a._usecode IN ('1910', '1920', '1930')
            THEN '1900'
        ELSE a._usecode
    END) AS usecode,
    -- In-use tenanted use types should all be 1900. Length is in agreement field.
    (CASE
        WHEN a._usecode IN ('1910', '1920', '1930')
            THEN 'IN USE-TENANTED'
        ELSE a._usetype
    END) AS usetype,
    -- Parse use codes to create categories
    (CASE
        WHEN a._usecode LIKE '15%' THEN '3'
        WHEN a._usecode LIKE '14%' THEN '2'
        WHEN a._usecode IS NULL OR a._usecode LIKE '16%' THEN NULL
        ELSE '1'
    END) AS category,
    -- Parse use codes to create expanded categories
    (CASE
        WHEN
            a._usecode LIKE '01%'
            OR a._usecode = '1310'
            OR a._usecode = '1340'
            OR a._usecode = '1341'
            OR a._usecode = '1349' THEN '1'
        WHEN a._usecode LIKE '02%' THEN '2'
        WHEN
            a._usecode LIKE '03%'
            OR a._usecode LIKE '04%'
            OR a._usecode = '1330' THEN '3'
        WHEN
            a._usecode LIKE '05%'
            OR a._usecode LIKE '12%'
            OR a._usecode = '1390' THEN '4'
        WHEN
            a._usecode LIKE '06%'
            OR a._usecode LIKE '07%' THEN '5'
        WHEN
            a._usecode LIKE '19%'
            OR a._usecode = '1342' THEN '6'
        WHEN
            a._usecode LIKE '08%'
            OR a._usecode LIKE '09%'
            OR a._usecode LIKE '10%'
            OR a._usecode LIKE '11%'
            OR a._usecode = '1312'
            OR a._usecode = '1313'
            OR a._usecode = '1350'
            OR a._usecode = '1360'
            OR a._usecode = '1370'
            OR a._usecode = '1380' THEN '7'
        WHEN
            a._usecode LIKE '15%'
            OR a._usecode = '1420' THEN '8'
        WHEN
            a._usecode = '1410'
            OR a._usecode = '1400' THEN '9'
    END) AS expandcat,
    -- Parse use codes to create expanded category descriptions
    (CASE
        WHEN
            a._usecode LIKE '01%'
            OR a._usecode = '1310'
            OR a._usecode = '1340'
            OR a._usecode = '1341'
            OR a._usecode = '1349' THEN 'OFFICE USE'
        WHEN a._usecode LIKE '02%' THEN 'EDUCATIONAL USE'
        WHEN
            a._usecode LIKE '03%'
            OR a._usecode LIKE '04%'
            OR a._usecode = '1330' THEN 'CULTURAL & RECREATIONAL USE'
        WHEN
            a._usecode LIKE '05%'
            OR a._usecode LIKE '12%'
            OR a._usecode = '1390' THEN 'PUBLIC SAFETY & CRIMINAL JUSTICE USE'
        WHEN
            a._usecode LIKE '06%'
            OR a._usecode LIKE '07%' THEN 'HEALTH & SOCIAL SERVICES USE'
        WHEN
            a._usecode LIKE '19%'
            OR a._usecode = '1342' THEN 'LEASED OUT TO PRIVATE TENANT'
        WHEN
            a._usecode LIKE '08%'
            OR a._usecode LIKE '09%'
            OR a._usecode LIKE '10%'
            OR a._usecode LIKE '11%'
            OR a._usecode = '1312'
            OR a._usecode = '1313'
            OR a._usecode = '1350'
            OR a._usecode = '1360'
            OR a._usecode = '1370'
            OR a._usecode = '1380' THEN 'MAINTENANCE, STORAGE, & INFRASTRUCTURE USE'
        WHEN
            a._usecode LIKE '15%'
            OR a._usecode = '1420' THEN 'PROPERTY WITH NO USE'
        WHEN
            a._usecode = '1410'
            OR a._usecode = '1400' THEN 'PROPERTY WITH RESIDENTIAL USE'
    END) AS excatdesc
FROM usetype_mapped AS a

-- geometries DCP assigned to projects by hand or with one-off scripts, kept as seeds and a
-- static SQL dump. Their legacy `datasource` and `dataname` are null.
WITH manual_geoms_2020 AS (
    SELECT
        maprojid,
        'dcp_manual_geoms_2020'::text AS candidate,
        CASE
            WHEN footprint_project_geomsource ~* 'AD Sprint' THEN 'EP 2020'
            ELSE footprint_project_geomsource
        END AS geomsource,
        ST_SETSRID(ST_GEOMFROMTEXT(geometry), 4326) AS geom
    FROM {{ ref('dcp_manual_geoms_2020') }}
    WHERE geometry IS NOT NULL
),

-- DCP's hand-assigned locations, by building (centroid), tax lot (centroid), or park
manual_location_geoms AS (
    SELECT
        m.maprojid,
        COALESCE(ST_CENTROID(bldg.wkb_geometry), ST_CENTROID(lot.wkb_geometry), park.wkb_geometry) AS geom
    FROM {{ ref('dcp_manual_locations') }} AS m
    LEFT JOIN {{ ref('stg__doitt_buildingfootprints') }} AS bldg
        ON m.bin::bigint = bldg.bin::bigint
    LEFT JOIN {{ ref('stg__dcp_mappluto_wi') }} AS lot
        ON m.bbl = lot.bbl::numeric::bigint::text
    LEFT JOIN {{ ref('stg__dpr_parksproperties') }} AS park
        ON m.gispropnum = park.gispropnum
),

manual_locations AS (
    SELECT
        maprojid,
        'dcp_manual_locations'::text AS candidate,
        'DCP manual'::text AS geomsource,
        ST_MULTI(ST_UNION(geom)) AS geom
    FROM manual_location_geoms
    WHERE geom IS NOT NULL
    GROUP BY maprojid
),

dcp_json AS (
    SELECT
        maprojid,
        'dcp_json'::text AS candidate,
        'DCP_geojson'::text AS geomsource,
        ST_SETSRID(geom::geometry, 4326) AS geom
    FROM {{ ref('dcp_json') }}
    WHERE geom IS NOT NULL
),

sprints AS (
    SELECT
        maprojid,
        'sprints'::text AS candidate,
        geomsource,
        geom
    FROM {{ source('cpdb_legacy_pipeline', 'sprints') }}
    WHERE geom IS NOT NULL
),

all_candidates AS (
    SELECT * FROM manual_geoms_2020
    UNION ALL
    SELECT * FROM manual_locations
    UNION ALL
    SELECT * FROM dcp_json
    UNION ALL
    SELECT * FROM sprints
)

SELECT
    maprojid,
    candidate,
    geomsource,
    NULL::text AS datasource,
    NULL::text AS dataname,
    geom
FROM all_candidates

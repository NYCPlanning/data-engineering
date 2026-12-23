{{ config(materialized='table') }}

-- Linearized curves, as loaded: packaging re-curves them from templatedb_curve_polygons_arcs
SELECT
    id,
    name,
    geom AS wkb_geometry
FROM {{ source('tdb_sources', 'template_curve_polygons') }}
ORDER BY id

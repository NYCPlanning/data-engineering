{{ config(materialized='table') }}

-- a point inside each lot, rather than its centroid, so the line ends on the lot
WITH lot_point AS (
    SELECT bbl, ST_PointOnSurface(geom) AS geom
    FROM {{ ref('stg_mappluto') }}
)

SELECT
    pair.bbl_a,
    pair.bbl_b,
    ST_MakeLine(point_a.geom, point_b.geom) AS geom
FROM {{ ref('int_lot_pairs') }} AS pair
INNER JOIN lot_point AS point_a ON pair.bbl_a = point_a.bbl
INNER JOIN lot_point AS point_b ON pair.bbl_b = point_b.bbl

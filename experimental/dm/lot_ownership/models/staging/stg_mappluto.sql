SELECT
    bbl::BIGINT::VARCHAR AS bbl,
    geom
FROM {{ source('recipes', 'dcp_mappluto_clipped') }}

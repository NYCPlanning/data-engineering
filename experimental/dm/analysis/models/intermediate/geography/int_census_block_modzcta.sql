-- one row per 2020 block in a modZCTA. modZCTAs are built from 2010 blocks, so a block is placed by a point inside it
-- rather than by overlap, which would split blocks along small differences between the two vintages' lines.
SELECT
    block.bctcb2020,
    modzcta.modzcta
FROM {{ ref('stg_dcp__cb2020') }} AS block
INNER JOIN {{ ref('stg_dohmh__modzcta') }} AS modzcta ON ST_Within(ST_PointOnSurface(block.geom), modzcta.geom)

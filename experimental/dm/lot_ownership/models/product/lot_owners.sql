-- is_in_white_plains_road_study is temporary, for sharing results with the study's planners.
SELECT
    * EXCLUDE (borough_block, geom),
    bbl IN (SELECT bbl FROM {{ ref('white_plains_road_owner_groups') }}) AS is_in_white_plains_road_study,
    geom
FROM {{ ref('dim_lot') }}
WHERE borough IN ('{{ var("output_boroughs") | join("', '") }}')

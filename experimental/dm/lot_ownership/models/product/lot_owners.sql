SELECT * EXCLUDE (borough_block)
FROM {{ ref('dim_lot') }}
WHERE borough IN ('{{ var("output_boroughs") | join("', '") }}')

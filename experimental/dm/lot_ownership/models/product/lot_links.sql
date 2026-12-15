SELECT *
FROM {{ ref('dim_lot_pair') }}
WHERE
    borough_a IN ('{{ var("output_boroughs") | join("', '") }}')
    OR borough_b IN ('{{ var("output_boroughs") | join("', '") }}')

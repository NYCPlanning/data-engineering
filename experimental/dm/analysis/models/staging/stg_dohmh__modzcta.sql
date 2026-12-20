SELECT
    "MODZCTA" AS modzcta,
    label AS zctas,
    geom
FROM {{ source('sources', 'dohmh_modzcta_2010') }}

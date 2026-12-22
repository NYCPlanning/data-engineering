-- One row per 2020 tract. boroct2020 is DCP's tract code: the borough code, then the Census Bureau's 6-digit tract.
SELECT
    CASE county WHEN '061' THEN '1' WHEN '005' THEN '2' WHEN '047' THEN '3' WHEN '081' THEN '4' WHEN '085' THEN '5' END
    || tract AS boroct2020,
    P1_001N::integer AS population,
    (P1_001N::integer - P5_001N::integer) AS population_in_households,
    H1_001N::integer AS housing_units,
    H1_002N::integer AS occupied_housing_units,
    H1_003N::integer AS vacant_housing_units,
    P5_001N::integer AS group_quarters_population
FROM {{ source('sources', 'census_dec_2020_pl_tract') }}

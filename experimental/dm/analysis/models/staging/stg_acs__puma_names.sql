SELECT
    PUMA5 AS puma,
    -- drop the trailing "; New York" state name
    split_part(NAME, ';', 1) AS puma_name
FROM {{ source('sources', 'acs_geos_1y_2024') }}
WHERE GEO_ID LIKE '795P200US3604%'

-- One row per geography, geoid, and variable. Blocks are kept out (see stg_pff__block_population), and so are
-- council districts, which this project doesn't use. Council district geoids (CCD1 to CCD51) share lengths with
-- CDTAs and other geographies, so they're matched by prefix first.
WITH unioned AS (
    SELECT * FROM {{ source('sources', 'pff_decennial_2010') }}
    UNION ALL
    SELECT * FROM {{ source('sources', 'pff_decennial_2020') }}
),

classified AS (
    SELECT
        *,
        CASE
            WHEN geoid LIKE 'CCD%' THEN 'council_district'
            WHEN geoid = '0' THEN 'city'
            WHEN length(geoid) = 1 THEN 'borough'
            WHEN length(geoid) = 3 THEN 'community_district'
            WHEN length(geoid) = 4 THEN 'cdta'
            WHEN length(geoid) = 6 THEN 'nta'
            WHEN length(geoid) = 7 THEN 'census_tract'
        END AS geography
    FROM unioned
)

SELECT
    year::integer AS census_year,
    geography,
    geoid,
    variable AS pff_variable,
    value
FROM classified
WHERE geography IS NOT NULL AND geography <> 'council_district'

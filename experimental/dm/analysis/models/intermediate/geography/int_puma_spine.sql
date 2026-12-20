-- Names look like "NYC-Manhattan Community Districts 1 & 2--Financial District & Greenwich Village PUMA"
WITH names AS (
    SELECT * FROM {{ ref('stg_acs__puma_names') }}
),

boroughs AS (
    SELECT * FROM {{ ref('int_borough_spine') }}
)

SELECT
    names.puma,
    names.puma_name,
    boroughs.boro_code,
    regexp_extract(names.puma_name, 'Community Districts? ([0-9 &]+)--', 1) AS community_district_numbers
FROM names
INNER JOIN boroughs ON names.puma_name LIKE 'NYC-' || boroughs.boro_name || ' Community District%'

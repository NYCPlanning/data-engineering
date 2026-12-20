-- The PUMA each community district is in, from the district numbers in PUMA names. Joint interest areas
-- aren't named in any PUMA.
WITH pumas AS (
    SELECT * FROM {{ ref('int_puma_spine') }}
),

district_numbers AS (
    SELECT
        puma,
        boro_code,
        trim(unnest(string_split(community_district_numbers, '&')))::integer AS cd_number
    FROM pumas
)

SELECT
    boro_code * 100 + cd_number AS borocd,
    puma
FROM district_numbers

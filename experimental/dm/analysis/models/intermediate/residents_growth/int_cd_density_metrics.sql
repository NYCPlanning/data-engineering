SELECT
    district.borocd,
    district.shape_area_sqft / 43560 AS land_acres,
    census.population_2020_census / (district.shape_area_sqft / 43560) AS people_per_acre
FROM {{ ref('stg_dcp__cdboundaries') }} AS district
LEFT JOIN {{ ref('int_census_metrics') }} AS census ON census.geography = 'community_district' AND census.geoid = district.borocd::varchar

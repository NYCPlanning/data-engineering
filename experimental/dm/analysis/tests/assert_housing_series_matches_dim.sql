-- The series has to start at the dim's 2010 backcast and end at the 2020 census.
SELECT
    series.borocd,
    series.as_of_date,
    series.housing_units_from_2020_census
FROM {{ ref('agg_community_district_date') }} AS series
INNER JOIN {{ ref('dim_community_district') }} AS dim ON series.borocd = dim.borocd
WHERE
    (series.as_of_date = DATE '2010-04-01' AND series.housing_units_from_2020_census != dim.housing_units_2010_backcast)
    OR (series.as_of_date = DATE '2020-04-01' AND series.housing_units_from_2020_census != dim.housing_units_2020_census)

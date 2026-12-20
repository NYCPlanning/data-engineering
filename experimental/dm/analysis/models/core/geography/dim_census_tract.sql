SELECT
    spine.* EXCLUDE (geom),
    -- no 2000 counts below the borough yet
    census.* EXCLUDE (geography, geoid, population_2000_census),
    acs.* EXCLUDE (boroct2020),
    density.* EXCLUDE (boroct2020),
    housing.* EXCLUDE (boroct2020),
    spine.geom
FROM {{ ref('int_census_tract_spine') }} AS spine
LEFT JOIN {{ ref('int_census_metrics') }} AS census ON census.geography = 'census_tract' AND census.geoid = spine.boroct2020::varchar
LEFT JOIN {{ ref('int_census_tract_acs_metrics') }} AS acs ON spine.boroct2020 = acs.boroct2020
LEFT JOIN {{ ref('int_census_tract_density_metrics') }} AS density ON spine.boroct2020 = density.boroct2020
LEFT JOIN {{ ref('int_census_tract_housing_metrics') }} AS housing ON spine.boroct2020 = housing.boroct2020
ORDER BY spine.boroct2020

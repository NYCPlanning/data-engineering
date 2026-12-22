SELECT
    spine.* EXCLUDE (geom),
    types.nta_type_name,
    -- no 2000 counts below the borough yet
    census.* EXCLUDE (geography, geoid, population_2000_census),
    acs.* EXCLUDE (nta2020),
    density.* EXCLUDE (nta2020),
    housing.housing_units_2024_end,
    kpdb.projected_net_units_2025_2034,
    kpdb.projected_net_units_2025_2029,
    kpdb.projected_net_units_2030_2034,
    housing.projected_housing_units_2034_end,
    spine.geom
FROM {{ ref('int_nta_spine') }} AS spine
LEFT JOIN {{ ref('int_nta_type_features') }} AS types ON spine.nta2020 = types.nta2020
LEFT JOIN {{ ref('int_census_metrics') }} AS census ON census.geography = 'nta' AND census.geoid = spine.nta2020::varchar
LEFT JOIN {{ ref('int_nta_acs_metrics') }} AS acs ON spine.nta2020 = acs.nta2020
LEFT JOIN {{ ref('int_nta_density_metrics') }} AS density ON spine.nta2020 = density.nta2020
LEFT JOIN {{ ref('int_nta_housing_metrics') }} AS housing ON spine.nta2020 = housing.nta2020
LEFT JOIN {{ ref('int_nta_kpdb_projection_metrics') }} AS kpdb ON spine.nta2020 = kpdb.nta2020
ORDER BY spine.nta2020

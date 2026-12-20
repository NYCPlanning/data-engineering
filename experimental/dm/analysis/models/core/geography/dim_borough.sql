SELECT
    spine.*,
    acs.* EXCLUDE (boro_code),
    census.* EXCLUDE (geography, geoid),
    tcol.* EXCLUDE (boro_name)
FROM {{ ref('int_borough_spine') }} AS spine
LEFT JOIN {{ ref('int_borough_acs_metrics') }} AS acs ON spine.boro_code = acs.boro_code
LEFT JOIN {{ ref('int_census_metrics') }} AS census ON census.geography = 'borough' AND census.geoid = spine.boro_code::varchar
LEFT JOIN {{ ref('int_borough_tcol_features') }} AS tcol ON spine.boro_name = tcol.boro_name
ORDER BY spine.boro_code

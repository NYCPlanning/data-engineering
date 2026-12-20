SELECT
    spine.*,
    acs.* EXCLUDE (boro_code),
    tcol.* EXCLUDE (boro_name)
FROM {{ ref('int_borough_spine') }} AS spine
LEFT JOIN {{ ref('int_borough_acs_metrics') }} AS acs ON spine.boro_code = acs.boro_code
LEFT JOIN {{ ref('int_borough_tcol_features') }} AS tcol ON spine.boro_name = tcol.boro_name
ORDER BY spine.boro_code

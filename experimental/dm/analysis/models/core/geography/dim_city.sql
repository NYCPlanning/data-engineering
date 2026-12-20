-- One row for New York City, with the citywide figures dim_borough has per borough.
SELECT
    'New York City' AS city_name,
    acs.*,
    tcol.*
FROM {{ ref('int_city_acs_metrics') }} AS acs
CROSS JOIN {{ ref('int_city_tcol_features') }} AS tcol

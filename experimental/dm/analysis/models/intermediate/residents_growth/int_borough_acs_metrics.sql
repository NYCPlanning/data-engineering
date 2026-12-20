SELECT
    borough.boro_code,
    max(acs.estimate) FILTER (WHERE acs.pff_variable = 'mdfaminc') AS median_family_income_acs,
    max(acs.margin_of_error) FILTER (WHERE acs.pff_variable = 'mdfaminc') AS median_family_income_acs_moe,
    {{ rent_burden_and_insurance_metrics() }}
FROM {{ ref('int_borough_spine') }} AS borough
-- joined as text: other geographies' geoids, like BK0101, don't cast to integer
INNER JOIN {{ ref('stg_pff__acs') }} AS acs ON acs.geography = 'borough' AND acs.geoid = borough.boro_code::varchar
GROUP BY borough.boro_code

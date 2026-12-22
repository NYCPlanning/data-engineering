SELECT
    max(estimate) FILTER (WHERE pff_variable = 'mdfaminc') AS median_family_income_acs,
    max(margin_of_error) FILTER (WHERE pff_variable = 'mdfaminc') AS median_family_income_acs_moe,
    {{ rent_burden_and_insurance_metrics() }}
FROM {{ ref('stg_pff__acs') }}
WHERE geography = 'city'

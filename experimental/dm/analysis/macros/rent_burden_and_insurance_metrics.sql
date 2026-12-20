{#- Renter households by gross rent as a share of income, and people by health insurance coverage, as columns, from
    stg_pff__acs rows grouped by geography. -#}
{% macro rent_burden_and_insurance_metrics() -%}
    -- households whose rent share the ACS couldn't compute (no income or no cash rent) are left out, as the Census does
    sum(estimate) FILTER (
        WHERE pff_variable IN ('grpiu15', 'grpi15t19', 'grpi20t24', 'grpi25t29', 'grpi30pl')
    ) AS renter_households_rent_share_computed_acs,
    max(estimate) FILTER (WHERE pff_variable = 'grpi30pl') AS renter_households_rent_burdened_acs,
    max(estimate) FILTER (WHERE pff_variable = 'grpi50pl') AS renter_households_severely_rent_burdened_acs,
    sum(estimate) FILTER (WHERE pff_variable IN ('hins', 'nhins')) AS people_insurance_status_acs,
    max(estimate) FILTER (WHERE pff_variable = 'nhins') AS people_uninsured_acs
{%- endmacro %}

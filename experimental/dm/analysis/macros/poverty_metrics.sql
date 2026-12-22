{#-
People below the federal poverty level, families, and the people in families, as columns, from stg_pff__acs rows
grouped by geography. Counts, so they add up across geographies.
-#}
{% macro poverty_metrics() -%}
    sum(estimate) FILTER (WHERE pff_variable = 'pbwpv') AS people_below_poverty_acs,
    max(margin_of_error) FILTER (WHERE pff_variable = 'pbwpv') AS people_below_poverty_acs_moe,
    sum(estimate) FILTER (WHERE pff_variable = 'poppvu1') AS people_poverty_status_determined_acs,
    sum(estimate) FILTER (WHERE pff_variable = 'fam2') AS families_acs,
    sum(estimate) FILTER (WHERE pff_variable = 'pop_1') AS population_acs,
    -- PFF's base for average family size (avgfmsz), people in family households
    sum(estimate) FILTER (WHERE pff_variable = 'popinfms') AS people_in_families_acs
{%- endmacro %}

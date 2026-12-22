-- int_area_census_year_metrics as one row per area, with each census's counts as columns, for the dims.
{%- set counts = [
    'population', 'population_in_households', 'housing_units', 'occupied_housing_units', 'vacant_housing_units',
] %}
{%- set age_groups = ['under_18', '18_24', '25_44', '45_64', '65_plus'] %}
SELECT
    geography,
    geoid,
{%- for group in age_groups %}
    max(population_age_{{ group }}) FILTER (WHERE census_year = 2020) AS population_age_{{ group }}_2020_census,
{%- endfor %}
{%- for name in counts %}
{%- for year in [2010, 2020] %}
    max({{ name }}) FILTER (WHERE census_year = {{ year }}) AS {{ name }}_{{ year }}_census,
{%- endfor %}
{%- endfor %}
{%- for year in [2010, 2020] %}
    max(group_quarters_population) FILTER (WHERE census_year = {{ year }}) AS group_quarters_population_{{ year }}_census,
{%- endfor %}
    round(
        max(population_in_households) FILTER (WHERE census_year = 2020)
        / nullif(max(occupied_housing_units) FILTER (WHERE census_year = 2020), 0),
        2
    ) AS average_household_size_2020_census,
    max(population) FILTER (WHERE census_year = 2000) AS population_2000_census
FROM {{ ref('int_area_census_year_metrics') }}
GROUP BY geography, geoid

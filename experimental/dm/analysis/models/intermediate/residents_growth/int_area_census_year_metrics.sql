-- Census counts for every area smaller than the city, one row per census. 2010 and 2020 come from Population
-- FactFinder for boroughs, CDTAs, community districts, NTAs, and tracts. 2000 is boroughs only, population only,
-- from the Census Bureau's Vintage 2009 county file. The city's counts are in fact_city_census_year.
{%- set counts = {
    'pop1': 'population',
    'popinhh_1': 'population_in_households',
    'hunits': 'housing_units',
    'ochu_1': 'occupied_housing_units',
    'vachus': 'vacant_housing_units',
} %}
{%- set age_groups = {
    'under_18': ['popu18'],
    '18_24': ['age18t19', 'age20', 'age21', 'age22t24'],
    '25_44': ['age25t29', 'age30t34', 'age35t39', 'age40t44'],
    '45_64': ['age45t49', 'age50t54', 'age55t59', 'age60t61', 'age62t64'],
    '65_plus': ['pop65pl'],
} %}
WITH pff AS (
    SELECT
        geography,
        geoid,
        census_year,
    {%- for variable, name in counts.items() %}
        max(value) FILTER (WHERE pff_variable = '{{ variable }}')::integer AS {{ name }},
    {%- endfor %}
        -- everyone not in a household lives in group quarters (dorms, nursing homes, prisons, shelters)
        (max(value) FILTER (WHERE pff_variable = 'pop1') - max(value) FILTER (WHERE pff_variable = 'popinhh_1'))::integer
            AS group_quarters_population,
    {%- for group, variables in age_groups.items() %}
        sum(value) FILTER (WHERE pff_variable IN ('{{ variables | join("', '") }}'))::integer
            AS population_age_{{ group }}{{ "," if not loop.last }}
    {%- endfor %}
    FROM {{ ref('stg_pff__decennial') }}
    WHERE geography <> 'city'
    GROUP BY geography, geoid, census_year
),

census_2000 AS (
    SELECT DISTINCT
        'borough' AS geography,
        boro_code::varchar AS geoid,
        2000 AS census_year,
        census_2000 AS population
    FROM {{ ref('stg_census__pep_vintage_2009') }}
)

SELECT * FROM pff
UNION ALL BY NAME
SELECT * FROM census_2000

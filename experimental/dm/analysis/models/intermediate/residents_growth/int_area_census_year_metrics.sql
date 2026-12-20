-- Census counts for every area smaller than the city, one row per census.
--   2020: Census Bureau tracts, summed to NTAs, CDTAs, and boroughs, which are built from whole tracts. Community
--         districts aren't, so theirs come from Population FactFinder, which assigns blocks to districts.
--   2010: Population FactFinder, on 2020 boundaries.
--   2000: boroughs only, population only, from the Census Bureau's Vintage 2009 county file.
-- The city's counts are in fact_city_census_year.
{%- set counts = [
    'population', 'population_in_households', 'housing_units', 'occupied_housing_units', 'vacant_housing_units',
    'group_quarters_population',
] %}
{%- set age_groups = ['under_18', '18_24', '25_44', '45_64', '65_plus'] %}
{%- set pff_counts = {
    'pop1': 'population',
    'popinhh_1': 'population_in_households',
    'hunits': 'housing_units',
    'ochu_1': 'occupied_housing_units',
    'vachus': 'vacant_housing_units',
} %}
{%- set pff_age_groups = {
    'under_18': ['popu18'],
    '18_24': ['age18t19', 'age20', 'age21', 'age22t24'],
    '25_44': ['age25t29', 'age30t34', 'age35t39', 'age40t44'],
    '45_64': ['age45t49', 'age50t54', 'age55t59', 'age60t61', 'age62t64'],
    '65_plus': ['pop65pl'],
} %}
{%- set tract_areas = {
    'census_tract': 'tract.boroct2020',
    'nta': 'spine.nta2020',
    'cdta': 'spine.cdta2020',
    'borough': 'left(tract.boroct2020, 1)',
} %}
WITH pff AS (
    SELECT
        geography,
        geoid,
        census_year,
    {%- for variable, name in pff_counts.items() %}
        max(value) FILTER (WHERE pff_variable = '{{ variable }}')::integer AS {{ name }},
    {%- endfor %}
        -- everyone not in a household lives in group quarters (dorms, nursing homes, prisons, shelters)
        (max(value) FILTER (WHERE pff_variable = 'pop1') - max(value) FILTER (WHERE pff_variable = 'popinhh_1'))::integer
            AS group_quarters_population,
    {%- for group, variables in pff_age_groups.items() %}
        sum(value) FILTER (WHERE pff_variable IN ('{{ variables | join("', '") }}'))::integer
            AS population_age_{{ group }}{{ "," if not loop.last }}
    {%- endfor %}
    FROM {{ ref('stg_pff__decennial') }}
    WHERE census_year = 2010 AND geography <> 'city' OR census_year = 2020 AND geography = 'community_district'
    GROUP BY geography, geoid, census_year
),

tracts_2020 AS (
    SELECT
        counts.*,
        age.* EXCLUDE (boroct2020, population)
    FROM {{ ref('stg_census__dec_2020_pl_tract') }} AS counts
    INNER JOIN {{ ref('stg_census__dec_2020_dhc_age_tract') }} AS age ON counts.boroct2020 = age.boroct2020
),

census_2020 AS (
{%- for geography, key in tract_areas.items() %}
    SELECT
        '{{ geography }}' AS geography,
        {{ key }} AS geoid,
        2020 AS census_year,
    {%- for name in counts %}
        sum(tract.{{ name }})::integer AS {{ name }},
    {%- endfor %}
    {%- for group in age_groups %}
        sum(tract.population_age_{{ group }})::integer AS population_age_{{ group }}{{ "," if not loop.last }}
    {%- endfor %}
    FROM tracts_2020 AS tract
    -- all-water tracts aren't in the boundary file and hold no one, so they drop out of NTAs and CDTAs
    LEFT JOIN {{ ref('int_census_tract_spine') }} AS spine ON tract.boroct2020 = spine.boroct2020
    WHERE {{ key }} IS NOT NULL
    GROUP BY {{ key }}
    {%- if not loop.last %}
    UNION ALL
    {%- endif %}
{%- endfor %}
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
SELECT * FROM census_2020
UNION ALL BY NAME
SELECT * FROM census_2000

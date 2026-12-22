WITH neighborhood_blocks AS (
    SELECT
        neighborhood.trie_neighborhood_id,
        block.borocd,
        block.population_2020
    FROM {{ ref('stg_trie__neighborhood_modzctas') }} AS neighborhood
    INNER JOIN {{ ref('int_census_block_modzcta') }} AS modzcta ON neighborhood.modzcta = modzcta.modzcta
    INNER JOIN {{ ref('int_census_block_spine') }} AS block ON modzcta.bctcb2020 = block.bctcb2020
),

population AS (
    SELECT
        neighborhood_blocks.trie_neighborhood_id,
        sum(neighborhood_blocks.population_2020) AS population_2020,
        sum(neighborhood_blocks.population_2020) FILTER (WHERE neighborhood_blocks.borocd = district.borocd)
            AS population_2020_in_named_district
    FROM neighborhood_blocks
    INNER JOIN {{ ref('stg_trie__neighborhood_community_districts') }} AS district
        ON neighborhood_blocks.trie_neighborhood_id = district.trie_neighborhood_id
    GROUP BY neighborhood_blocks.trie_neighborhood_id
),

modzctas AS (
    SELECT
        trie_neighborhood_id,
        string_agg(modzcta, ', ' ORDER BY modzcta) AS modzctas
    FROM {{ ref('stg_trie__neighborhood_modzctas') }}
    GROUP BY trie_neighborhood_id
)

SELECT
    neighborhood.trie_neighborhood_id,
    neighborhood.borough AS boro_name,
    neighborhood.neighborhood AS trie_neighborhood_name,
    modzctas.modzctas,
    district.borocd AS named_borocd,
    population.population_2020,
    100.0 * population.population_2020_in_named_district / population.population_2020
        AS pct_population_in_named_district
FROM {{ ref('stg_trie__neighborhoods') }} AS neighborhood
INNER JOIN modzctas ON neighborhood.trie_neighborhood_id = modzctas.trie_neighborhood_id
INNER JOIN population ON neighborhood.trie_neighborhood_id = population.trie_neighborhood_id
INNER JOIN {{ ref('stg_trie__neighborhood_community_districts') }} AS district
    ON neighborhood.trie_neighborhood_id = district.trie_neighborhood_id
ORDER BY neighborhood.trie_neighborhood_id

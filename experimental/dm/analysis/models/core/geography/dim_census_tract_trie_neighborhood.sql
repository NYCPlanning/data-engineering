WITH blocks AS (
    SELECT
        left(bctcb2020, 7) AS boroct2020,
        bctcb2020,
        population_2020
    FROM {{ ref('int_census_block_spine') }}
),

tracts AS (
    SELECT
        boroct2020,
        sum(population_2020) AS population_2020
    FROM blocks
    GROUP BY boroct2020
)

SELECT
    blocks.boroct2020,
    neighborhood.trie_neighborhood_id,
    sum(blocks.population_2020) AS population_2020,
    100.0 * sum(blocks.population_2020) / nullif(any_value(tracts.population_2020), 0) AS pct_of_tract_population
FROM blocks
INNER JOIN {{ ref('int_census_block_modzcta') }} AS modzcta ON blocks.bctcb2020 = modzcta.bctcb2020
INNER JOIN {{ ref('stg_trie__neighborhood_modzctas') }} AS neighborhood ON modzcta.modzcta = neighborhood.modzcta
INNER JOIN tracts ON blocks.boroct2020 = tracts.boroct2020
GROUP BY blocks.boroct2020, neighborhood.trie_neighborhood_id
ORDER BY blocks.boroct2020, neighborhood.trie_neighborhood_id

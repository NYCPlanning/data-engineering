-- Within each ACS vintage, every geography should add up to the same citywide total. A row here means a vintage is
-- missing areas, or has an area twice.
WITH totals AS (
    SELECT
        acs_end_year,
        geography,
        sum(population) AS population
    FROM {{ ref('fact_area_acs_year') }}
    GROUP BY acs_end_year, geography
)

SELECT
    acs_end_year,
    min(population) AS smallest_total,
    max(population) AS largest_total
FROM totals
GROUP BY acs_end_year
HAVING min(population) <> max(population)

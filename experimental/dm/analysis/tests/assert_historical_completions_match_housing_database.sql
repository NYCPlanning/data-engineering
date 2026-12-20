-- The Housing team's 2011-2020 completions should match the Housing Database's net units from new
-- buildings. 1% allows for jobs revised between Housing Database releases. Earlier decades can't be
-- checked: the Housing Database's completions are only complete from 2005.
WITH housing_database AS (
    SELECT sum(classa_net) AS housing_completions
    FROM {{ ref('fact_unit_completion') }}
    WHERE job_type = 'New Building' AND complete_year BETWEEN 2011 AND 2020
)

SELECT
    decades.housing_completions,
    housing_database.housing_completions AS housing_database_completions
FROM {{ ref('fact_city_decade') }} AS decades
CROSS JOIN housing_database
WHERE
    decades.decade = '2011-2020'
    AND abs(housing_database.housing_completions - decades.housing_completions) > 0.01 * decades.housing_completions

{{ config(tags=['after_geocode'], materialized='view') }}
-- Was part of sql/qc_modified_rows.sql.

WITH new AS (
    SELECT
        "BBL" AS bbl,
        "ADDRESS" AS address,
        "AGENCY" AS agency,
        ARRAY_AGG(DISTINCT "USETYPE") AS uses
    FROM {{ ref('colp') }}
    GROUP BY "BBL", "ADDRESS", "AGENCY"
), old AS (
    SELECT
        bbl::numeric::bigint,
        address,
        agency,
        ARRAY_AGG(DISTINCT usetype::text) AS uses
    FROM {{ source('recipe_sources', 'dcp_colp') }}
    GROUP BY bbl, address, agency
), all_diffs AS (
    SELECT
        new.bbl,
        new.address,
        new.agency,
        old.uses AS old_uses,
        new.uses AS new_uses
    FROM new
    INNER JOIN old ON
        new.bbl = old.bbl
        AND new.address = old.address
        AND new.agency = old.agency
        AND new.uses <> old.uses
)
SELECT
    old_uses[1] AS old_use,
    new_uses[1] AS new_use,
    COUNT(*) AS cnt
    -- ARRAY_AGG((bbl, address, agency)) AS locs
FROM all_diffs
WHERE ARRAY_LENGTH(new_uses, 1) = 1 AND ARRAY_LENGTH(old_uses, 1) = 1
GROUP BY old_uses[1], new_uses[1]
ORDER BY COUNT(*) DESC

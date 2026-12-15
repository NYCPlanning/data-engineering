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
        parcelname,
        ARRAY_AGG(DISTINCT usetype::text) AS uses
    FROM {{ source('recipe_sources', 'dcp_colp') }}
    GROUP BY bbl, address, agency, parcelname
), all_diffs AS (
    SELECT
        old.bbl,
        old.address,
        old.parcelname,
        old.agency,
        old.uses AS old_uses,
        new.uses AS new_uses
    FROM old LEFT JOIN new
        ON old.bbl = new.bbl AND old.address = new.address AND old.agency = new.agency
--WHERE 'HIGHER EDUCATION' = ANY(old.uses)
)
SELECT *
FROM all_diffs

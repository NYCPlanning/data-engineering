{{ config(tags=['after_geocode'], materialized='view') }}
-- Was part of sql/qc_modified_rows.sql.

WITH new AS (
    SELECT
        "BBL" AS bbl,
        "ADDRESS" AS address,
        "AGENCY" AS agency,
        "PARCELNAME" AS parcelname,
        ARRAY_AGG(DISTINCT "USETYPE") AS uses
    FROM {{ ref('colp') }}
    GROUP BY "BBL", "ADDRESS", "AGENCY", "PARCELNAME"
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
        new.bbl,
        new.address,
        new.parcelname,
        new.agency,
        old.uses AS old_uses,
        new.uses AS new_uses
    FROM new LEFT JOIN old
        ON new.bbl = old.bbl AND new.address = old.address AND new.agency = old.agency
--WHERE 'HIGHER EDUCATION' = ANY(new.uses)
)
SELECT *
FROM all_diffs

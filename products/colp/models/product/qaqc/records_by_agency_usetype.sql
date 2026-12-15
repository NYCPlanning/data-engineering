{{ config(tags=['after_geocode']) }}
-- Was part of sql/colp_qaqc.sql.

SELECT
    "AGENCY",
    "USETYPE",
    count(*) AS count
FROM {{ ref('colp') }}
GROUP BY "AGENCY", "USETYPE"

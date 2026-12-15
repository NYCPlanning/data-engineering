{{ config(tags=['after_geocode']) }}
-- Was part of sql/colp_qaqc.sql.

SELECT
    "USETYPE",
    count(*) AS count
FROM {{ ref('colp') }}
GROUP BY "USETYPE"

{{ config(tags=['after_geocode']) }}
-- Create QAQC tables of count of records by agency and usetype
-- Was part of sql/colp_qaqc.sql.

SELECT
    "AGENCY",
    count(*) AS count
FROM {{ ref('colp') }}
GROUP BY "AGENCY"

{{ config(tags=['after_geocode']) }}
-- Create QAQC table of version-to-version changes in the number of records per use type
-- Was part of sql/colp_qaqc.sql.

WITH
prev AS (
    SELECT
        data_library_version AS v_previous,
        usetype,
        count(*) AS num_records_previous
    FROM {{ source('recipe_sources', 'dcp_colp') }}
    GROUP BY v_previous, usetype
),
current AS (
    SELECT
        to_char(current_date, 'YYYY/MM/DD') AS v_current,
        "USETYPE" AS usetype,
        count(*) AS num_records_current
    FROM {{ ref('colp') }}
    GROUP BY "USETYPE"
)
SELECT
    p.usetype,
    c.usetype AS usetype_curr,
    p.v_previous,
    c.v_current,
    c.num_records_current,
    p.num_records_previous,
    c.num_records_current - p.num_records_previous AS difference
FROM prev AS p
FULL OUTER JOIN current AS c
    ON p.usetype = c.usetype

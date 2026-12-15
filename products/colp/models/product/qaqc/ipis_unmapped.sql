{{ config(tags=['after_geocode']) }}
-- Create QAQC table of unmappable input records
-- Was part of sql/colp_qaqc.sql.

SELECT
    a.*,
    b.geo_bbl,
    b.grc,
    b.rsn,
    b.msg
FROM {{ ref('stg__dcas_ipis') }} AS a
INNER JOIN {{ source('recipe_sources', 'dcas_ipis_geocodes') }} AS b
    ON
        a.bbl = b.input_bbl
        AND a.natural_key IN (
            SELECT DISTINCT natural_key FROM {{ ref('int__colp_with_uid') }}
            WHERE "XCOORD" IS NULL
        )

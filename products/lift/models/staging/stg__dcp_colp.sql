WITH colp AS (
    SELECT * FROM {{ source('recipe_sources', 'dcp_colp') }}
),

final AS (
    SELECT DISTINCT
        usetype,
        excatdesc
    FROM colp
    WHERE usetype IS NOT NULL
)

SELECT * FROM final

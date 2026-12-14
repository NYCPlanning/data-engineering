-- Each lot's IPIS use types rolled up to COLP's expanded categories, one row per bbl with
-- a use. LIFT has IPIS's abbreviated spellings ('NATURAL AREA/ETC'), so they're respelled
-- with COLP's own seed before matching COLP's use types.
WITH lift AS (
    SELECT bbl, primary_uses_text
    FROM {{ ref('stg__lift_csv') }}
    WHERE primary_uses_text IS NOT NULL
),

uses AS (
    SELECT DISTINCT
        bbl,
        TRIM(UNNEST(STRING_SPLIT(primary_uses_text, ','))) AS usetype
    FROM lift
),

spellings AS (
    SELECT source, cleaned FROM {{ ref('usetype_mappings') }}
),

colp AS (
    SELECT usetype, excatdesc FROM {{ ref('stg__dcp_colp') }}
),

categorized AS (
    SELECT
        uses.bbl,
        CASE
            WHEN colp.usetype IS NULL THEN 'Not in COLP'
            WHEN colp.excatdesc IS NULL THEN 'No COLP category'
            ELSE UPPER(LEFT(colp.excatdesc, 1)) || LOWER(SUBSTRING(colp.excatdesc, 2))
        END AS category
    FROM uses
    LEFT JOIN spellings ON uses.usetype = spellings.source
    LEFT JOIN colp ON COALESCE(spellings.cleaned, uses.usetype) = colp.usetype
),

final AS (
    SELECT
        bbl,
        -- Semicolons, since one category name has commas in it.
        STRING_AGG(DISTINCT category, '; ' ORDER BY category) AS primary_use_categories
    FROM categorized
    GROUP BY bbl
)

SELECT * FROM final

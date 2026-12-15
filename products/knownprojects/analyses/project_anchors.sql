-- One row per anchor, summarizing review_project_links, where the anchors are
-- defined. project_types.md explains them. DOB records that matched no
-- project are listed as their own anchor.
--
-- Run it with:
--   dbt show --select project_anchors --limit 20

WITH projects AS (
    SELECT
        *,
        record_ids || CASE WHEN dob_records > 0 THEN CONCAT(' (+', dob_records, ' DOB)') ELSE '' END AS example
    FROM {{ ref('review_project_links') }}
),

examples AS (
    SELECT
        anchor,
        STRING_AGG(example, '; ' ORDER BY rn) FILTER (WHERE rn <= 5) AS examples,
        MAX(example) FILTER (WHERE size_rank = 1) AS most_units_removed
    FROM (
        SELECT
            anchor,
            example,
            ROW_NUMBER() OVER (PARTITION BY anchor ORDER BY MD5(record_ids)) AS rn,
            ROW_NUMBER() OVER (
                PARTITION BY anchor ORDER BY COALESCE(units_gross - units_net, 0) DESC, record_ids
            ) AS size_rank
        FROM projects
    ) AS ranked
    GROUP BY anchor
),

anchors AS (
    SELECT
        anchor,
        COUNT(*) AS projects,
        SUM(records) AS non_dob_records,
        SUM(dob_records) AS dob_records,
        COUNT(*) FILTER (WHERE dob_records >= 10) AS with_10_plus_dob,
        ROUND(SUM(COALESCE(units_net, 0) + dob_units_net)) AS units_net,
        ROUND(SUM(units_gross)) AS non_dob_gross,
        ROUND(SUM(units_net)) AS non_dob_net
    FROM projects
    GROUP BY anchor
)

SELECT
    a.*,
    e.examples,
    e.most_units_removed
FROM anchors AS a
INNER JOIN examples AS e ON a.anchor = e.anchor
UNION ALL
SELECT
    'unmatched DOB' AS anchor,
    NULL AS projects,
    0 AS non_dob_records,
    COUNT(*) AS dob_records,
    NULL AS with_10_plus_dob,
    ROUND(SUM(units_net)) AS units_net,
    NULL AS non_dob_gross,
    NULL AS non_dob_net,
    NULL AS examples,
    NULL AS most_units_removed
FROM {{ ref('kpdb') }}
WHERE project_id IS NULL
ORDER BY units_net DESC

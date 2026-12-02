-- One row per anchor: what holds a KPDB project together. project_types.md
-- explains the anchors. Every project has exactly one, checked in this order:
--   area    a record describes an area (a neighborhood study, or a ZAP
--           application DCP filed), not one development
--   site    one non-DOB record, or several whose geometries all overlap
--   linked  several non-DOB records, some pair of which doesn't overlap, so
--           they're grouped through other records or a correction
-- DOB records that matched no project are listed as their own anchor.
--
-- Run it with:
--   dbt show --select project_anchors --limit 20

WITH kpdb AS (
    SELECT
        k.project_id,
        k.source,
        k.record_id::text AS record_id,
        k.units_gross,
        k.units_net,
        k.geometry,
        (
            k.source IN (
                'Neighborhood Study Projected Development Sites',
                'Future Neighborhood Studies'
            )
            OR (k.source = 'DCP Application' AND a.applicanttype = 'DCP')
        ) AS is_area
    FROM {{ ref('kpdb') }} AS k
    LEFT JOIN {{ source('build_tables', 'dcp_application') }} AS a
        ON k.source = 'DCP Application' AND k.record_id::text = a.record_id
),

non_dob AS (
    SELECT *
    FROM kpdb
    WHERE source != 'DOB' AND project_id IS NOT NULL
),

-- projects where every pair of non-DOB records overlaps
all_overlapping AS (
    SELECT
        a.project_id,
        BOOL_AND(ST_INTERSECTS(a.geometry, b.geometry)) AS all_overlap
    FROM non_dob AS a
    INNER JOIN non_dob AS b
        ON a.project_id = b.project_id AND a.record_id < b.record_id
    GROUP BY a.project_id
),

projects AS (
    SELECT
        k.project_id,
        COUNT(*) FILTER (WHERE k.source != 'DOB') AS n_records,
        COUNT(*) FILTER (WHERE k.source = 'DOB') AS n_dob,
        SUM(k.units_net) AS units_net,
        SUM(k.units_gross) FILTER (WHERE k.source != 'DOB') AS non_dob_gross,
        SUM(k.units_net) FILTER (WHERE k.source != 'DOB') AS non_dob_net,
        STRING_AGG(k.record_id, ' + ' ORDER BY k.record_id) FILTER (WHERE k.source != 'DOB') AS non_dob_records,
        CASE
            WHEN BOOL_OR(k.is_area) THEN 'area'
            WHEN COALESCE(BOOL_AND(o.all_overlap), TRUE) THEN 'site'
            ELSE 'linked'
        END AS anchor
    FROM kpdb AS k
    LEFT JOIN all_overlapping AS o ON k.project_id = o.project_id
    WHERE k.project_id IS NOT NULL
    GROUP BY k.project_id
),

examples AS (
    SELECT
        anchor,
        STRING_AGG(example, '; ' ORDER BY rn) FILTER (WHERE rn <= 5) AS examples,
        MAX(example) FILTER (WHERE size_rank = 1) AS most_units_removed
    FROM (
        SELECT
            anchor,
            non_dob_records || CASE WHEN n_dob > 0 THEN CONCAT(' (+', n_dob, ' DOB)') ELSE '' END AS example,
            ROW_NUMBER() OVER (PARTITION BY anchor ORDER BY MD5(non_dob_records)) AS rn,
            ROW_NUMBER() OVER (
                PARTITION BY anchor ORDER BY COALESCE(non_dob_gross - non_dob_net, 0) DESC, non_dob_records
            ) AS size_rank
        FROM projects
    ) AS ranked
    GROUP BY anchor
),

anchors AS (
    SELECT
        anchor,
        COUNT(*) AS projects,
        SUM(n_records) AS non_dob_records,
        SUM(n_dob) AS dob_records,
        COUNT(*) FILTER (WHERE n_dob >= 10) AS with_10_plus_dob,
        ROUND(SUM(units_net)) AS units_net,
        ROUND(SUM(non_dob_gross)) AS non_dob_gross,
        ROUND(SUM(non_dob_net)) AS non_dob_net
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
FROM kpdb
WHERE project_id IS NULL
ORDER BY units_net DESC

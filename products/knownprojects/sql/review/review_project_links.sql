{{ config(materialized='table', tags=['review']) }}

-- One row per KPDB project: its anchor and how its non-DOB records connect.
-- project_types.md explains the anchors. Every project has exactly one,
-- checked in this order:
--   area    a record describes an area (a neighborhood study, or a ZAP
--           application DCP filed), not one development
--   site    one non-DOB record, or several whose geometries all intersect
--   linked  several non-DOB records, some pair of which doesn't intersect

WITH records AS (
    SELECT * FROM {{ ref('review_project_records') }}
),

-- Records in other projects that intersect records in two or more of this
-- project's geometry groups. Clustering chains records through these, then
-- can drop the chaining record from the cluster while keeping the rest of it.
outside_links AS (
    SELECT
        r.project_id,
        o.record_id::text AS linked_through
    FROM records AS r
    INNER JOIN {{ ref('kpdb') }} AS k
        ON r.project_id = k.project_id AND r.record_id = k.record_id::text
    INNER JOIN {{ ref('kpdb') }} AS o
        ON
            ST_INTERSECTS(k.geometry, o.geometry)
            AND k.project_id != o.project_id
            AND o.source NOT IN (
                'DOB',
                'Neighborhood Study Rezoning Commitments',
                'Future Neighborhood Studies'
            )
    WHERE
        r.project_id IN (
            SELECT project_id FROM records
            GROUP BY project_id
            HAVING COUNT(DISTINCT component) > 1
        )
    GROUP BY r.project_id, o.record_id
    HAVING COUNT(DISTINCT r.component) > 1
),

linked_through AS (
    SELECT
        project_id,
        STRING_AGG(linked_through, ', ' ORDER BY linked_through) AS linked_through
    FROM outside_links
    GROUP BY project_id
),

dob AS (
    SELECT
        project_id,
        COUNT(*) AS dob_records,
        SUM(units_net) AS dob_units_net
    FROM {{ ref('kpdb') }}
    WHERE source = 'DOB' AND project_id IS NOT NULL
    GROUP BY project_id
),

projects AS (
    SELECT
        project_id,
        COUNT(*) AS records,
        STRING_AGG(record_id, ' + ' ORDER BY record_id) AS record_ids,
        SUM(units_gross) AS units_gross,
        SUM(units_net) AS units_net,
        COUNT(*) FILTER (WHERE NOT has_units) AS zero_unit_records,
        BOOL_OR(is_area) AS has_area_record,
        BOOL_AND(overlapping_records = records_in_project - 1) AS all_intersect,
        COUNT(DISTINCT component) AS geometry_groups,
        COUNT(*) FILTER (
            WHERE overlapping_records = 0 AND records_in_project > 1
        ) AS isolated_records,
        COUNT(*) FILTER (WHERE holds_project_together) AS records_holding_project_together,
        COUNT(DISTINCT component) FILTER (WHERE has_units) AS unit_groups,
        COUNT(DISTINCT unit_component) AS unit_groups_without_zero_unit_records,
        BOOL_OR(in_project_correction) AS has_project_correction,
        MAX(farthest_part_gap_ft) AS farthest_part_gap_ft
    FROM (
        SELECT
            *,
            project_records AS records_in_project
        FROM records
    ) AS r
    GROUP BY project_id
)

SELECT
    p.project_id,
    CASE
        WHEN p.has_area_record THEN 'area'
        WHEN p.all_intersect THEN 'site'
        ELSE 'linked'
    END AS anchor,
    p.records,
    p.record_ids,
    p.units_gross,
    p.units_net,
    COALESCE(d.dob_records, 0) AS dob_records,
    COALESCE(d.dob_units_net, 0) AS dob_units_net,
    p.zero_unit_records,
    p.geometry_groups,
    p.isolated_records,
    p.records_holding_project_together,
    p.unit_groups_without_zero_unit_records > p.unit_groups AS zero_unit_records_join_units,
    p.has_project_correction,
    lt.linked_through,
    p.farthest_part_gap_ft
FROM projects AS p
LEFT JOIN dob AS d ON p.project_id = d.project_id
LEFT JOIN linked_through AS lt ON p.project_id = lt.project_id

{{ config(materialized='table', tags=['review']) }}

-- One row per non-DOB record in a KPDB project, with how its geometry connects
-- it to the project's other non-DOB records. Two records connect when their
-- geometries intersect. DOB records are left out: they join a project by
-- matching one of these records, not by forming it.

WITH RECURSIVE records AS (
    SELECT
        k.project_id,
        k.record_id::text AS record_id,
        k.source,
        k.units_gross,
        k.units_net,
        COALESCE(k.units_gross, 0) > 0 AS has_units,
        (
            k.source IN (
                'Neighborhood Study Projected Development Sites',
                'Future Neighborhood Studies'
            )
            OR (k.source = 'DCP Application' AND COALESCE(a.applicanttype = 'DCP', FALSE))
        ) AS is_area,
        k.geometry
    FROM {{ ref('kpdb') }} AS k
    LEFT JOIN {{ source('build_tables', 'dcp_application') }} AS a
        ON k.source = 'DCP Application' AND k.record_id::text = a.record_id
    WHERE k.source != 'DOB' AND k.project_id IS NOT NULL
),

-- both directions, so the walks below can follow an edge either way
edges AS (
    SELECT
        a.project_id,
        a.record_id AS from_id,
        b.record_id AS to_id,
        b.has_units AS to_has_units
    FROM records AS a
    INNER JOIN records AS b
        ON
            a.project_id = b.project_id
            AND a.record_id != b.record_id
            AND ST_INTERSECTS(a.geometry, b.geometry)
),

reach AS (
    SELECT
        project_id,
        record_id,
        record_id AS reached
    FROM records
    UNION
    SELECT
        r.project_id,
        r.record_id,
        e.to_id
    FROM reach AS r
    INNER JOIN edges AS e
        ON r.project_id = e.project_id AND r.reached = e.from_id
),

-- the same walk through records with units only
unit_reach AS (
    SELECT
        project_id,
        record_id,
        record_id AS reached
    FROM records
    WHERE has_units
    UNION
    SELECT
        r.project_id,
        r.record_id,
        e.to_id
    FROM unit_reach AS r
    INNER JOIN edges AS e
        ON
            r.project_id = e.project_id
            AND r.reached = e.from_id
            AND e.to_has_units
),

-- the same walk once per record left out, to find the records that hold
-- the rest of their project together
reach_without AS (
    SELECT
        x.project_id,
        x.record_id AS left_out,
        n.record_id,
        n.record_id AS reached
    FROM records AS x
    INNER JOIN records AS n
        ON x.project_id = n.project_id AND x.record_id != n.record_id
    UNION
    SELECT
        r.project_id,
        r.left_out,
        r.record_id,
        e.to_id
    FROM reach_without AS r
    INNER JOIN edges AS e
        ON
            r.project_id = e.project_id
            AND r.reached = e.from_id
            AND r.left_out != e.to_id
),

components AS (
    SELECT
        project_id,
        record_id,
        MIN(reached) AS component
    FROM reach
    GROUP BY project_id, record_id
),

unit_components AS (
    SELECT
        project_id,
        record_id,
        MIN(reached) AS unit_component
    FROM unit_reach
    GROUP BY project_id, record_id
),

project_components AS (
    SELECT
        project_id,
        COUNT(DISTINCT component) AS n_components
    FROM components
    GROUP BY project_id
),

components_without AS (
    SELECT
        project_id,
        left_out AS record_id,
        COUNT(DISTINCT component) AS n_components
    FROM (
        SELECT
            project_id,
            left_out,
            record_id,
            MIN(reached) AS component
        FROM reach_without
        GROUP BY project_id, left_out, record_id
    ) AS c
    GROUP BY project_id, left_out
),

overlap_counts AS (
    SELECT
        project_id,
        from_id AS record_id,
        COUNT(*) AS n_overlapping
    FROM edges
    GROUP BY project_id, from_id
),

-- for each part of a multipart geometry, the distance to its nearest other
-- part. A large value means one piece sits far from the rest of the record.
parts AS (
    SELECT
        r.project_id,
        r.record_id,
        d.path[1] AS part,
        ST_TRANSFORM(d.geom, 2263) AS geom
    FROM records AS r,
        LATERAL ST_DUMP(r.geometry) AS d
    WHERE ST_NUMGEOMETRIES(r.geometry) > 1
),

part_gaps AS (
    SELECT
        project_id,
        record_id,
        MAX(nearest_ft) AS farthest_part_gap_ft
    FROM (
        SELECT
            a.project_id,
            a.record_id,
            a.part,
            MIN(ST_DISTANCE(a.geom, b.geom)) AS nearest_ft
        FROM parts AS a
        INNER JOIN parts AS b
            ON
                a.project_id = b.project_id
                AND a.record_id = b.record_id
                AND a.part != b.part
        GROUP BY a.project_id, a.record_id, a.part
    ) AS nearest
    GROUP BY project_id, record_id
),

project_corrections AS (
    SELECT DISTINCT TRIM(listed.record_id) AS record_id
    FROM {{ source('corrections', 'corrections_project') }} AS c,
        LATERAL UNNEST(
            STRING_TO_ARRAY(REPLACE(c.record_id, ' ', ''), ',')
            || c.record_id_match
        ) AS listed (record_id)
    WHERE listed.record_id IS NOT NULL
)

SELECT
    r.project_id,
    r.record_id,
    r.source,
    r.units_gross,
    r.units_net,
    r.has_units,
    r.is_area,
    COUNT(*) OVER (PARTITION BY r.project_id) AS project_records,
    COALESCE(o.n_overlapping, 0) AS overlapping_records,
    c.component,
    u.unit_component,
    COALESCE(w.n_components > p.n_components, FALSE) AS holds_project_together,
    pc.record_id IS NOT NULL AS in_project_correction,
    ROUND(g.farthest_part_gap_ft::numeric) AS farthest_part_gap_ft
FROM records AS r
INNER JOIN components AS c
    ON r.project_id = c.project_id AND r.record_id = c.record_id
INNER JOIN project_components AS p
    ON r.project_id = p.project_id
LEFT JOIN unit_components AS u
    ON r.project_id = u.project_id AND r.record_id = u.record_id
LEFT JOIN components_without AS w
    ON r.project_id = w.project_id AND r.record_id = w.record_id
LEFT JOIN overlap_counts AS o
    ON r.project_id = o.project_id AND r.record_id = o.record_id
LEFT JOIN part_gaps AS g
    ON r.project_id = g.project_id AND r.record_id = g.record_id
LEFT JOIN project_corrections AS pc
    ON r.record_id = pc.record_id

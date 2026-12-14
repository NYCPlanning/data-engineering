-- One row per type of KPDB project, simplest first, with counts and five
-- example projects each. Every project falls into exactly one type. Records
-- that end up in no project are listed first. project_types.md explains the
-- types.
--
-- Run it with:
--   dbt show --select project_types --limit 20

WITH kpdb AS (
    SELECT
        project_id,
        source,
        record_id::text AS record_id,
        units_net,
        CASE source
            WHEN 'DOB' THEN 'DOB'
            WHEN 'DCP Application' THEN 'ZAP'
            WHEN 'HPD RFPs' THEN 'HPD RFP'
            WHEN 'EDC Projected Projects' THEN 'EDC'
            WHEN 'Empire State Development Projected Projects' THEN 'ESD'
            WHEN 'Neighborhood Study Rezoning Commitments' THEN 'NS commitment'
            WHEN 'Neighborhood Study Projected Development Sites' THEN 'NS projected site'
            WHEN 'Future Neighborhood Studies' THEN 'NS future study'
            WHEN 'DCP Planner-Added Projects' THEN 'planner-added'
            ELSE source
        END AS source_label
    FROM {{ ref('kpdb') }}
),

-- records built from more than one row of their source file
collapsed AS (
    SELECT record_id::text AS record_id
    FROM {{ source('build_tables', 'combined') }}
    WHERE CARDINALITY(record_id_input) > 1
),

-- a DOB record in more than one project counts in each
shared_dob AS (
    SELECT record_id
    FROM kpdb
    WHERE source = 'DOB' AND project_id IS NOT NULL
    GROUP BY record_id
    HAVING COUNT(*) > 1
),

project_corrected_records AS (
    SELECT DISTINCT TRIM(named.record_id) AS record_id
    FROM {{ source('corrections', 'corrections_project') }} AS c
    CROSS JOIN
        LATERAL
        UNNEST(STRING_TO_ARRAY(c.record_id, ',') || c.record_id_match) AS named (record_id)
    WHERE named.record_id IS NOT NULL
),

dob_matched_by_correction AS (
    SELECT
        record_id_dob::text AS record_id_dob,
        record_id::text AS record_id
    FROM {{ source('corrections', 'corrections_dob_match') }}
    WHERE LOWER(TRIM(action)) = 'add'
),

projects AS (
    SELECT
        p.project_id,
        COUNT(*) FILTER (WHERE p.source != 'DOB') AS n_records,
        COUNT(DISTINCT p.source) FILTER (WHERE p.source != 'DOB') AS n_sources,
        COUNT(*) FILTER (WHERE p.source = 'DOB') AS n_dob,
        SUM(p.units_net) AS units_net,
        STRING_AGG(DISTINCT p.source_label, ' + ' ORDER BY p.source_label) FILTER (WHERE p.source != 'DOB') AS sources,
        -- non-DOB record IDs are what a reviewer looks up
        STRING_AGG(p.record_id, ' + ' ORDER BY p.record_id) FILTER (WHERE p.source != 'DOB') AS non_dob_records,
        MIN(p.record_id) AS sort_key,
        BOOL_OR(p.record_id IN (SELECT record_id FROM project_corrected_records)) AS corrected,
        BOOL_OR(p.record_id IN (SELECT record_id FROM shared_dob)) AS has_shared_dob,
        BOOL_OR(p.record_id IN (SELECT record_id FROM collapsed)) AS has_collapsed,
        BOOL_OR(
            EXISTS (
                SELECT FROM dob_matched_by_correction AS d
                INNER JOIN kpdb AS member ON d.record_id = member.record_id
                WHERE d.record_id_dob = p.record_id AND member.project_id = p.project_id
            )
        ) AS has_dob_by_correction
    FROM kpdb AS p
    WHERE p.project_id IS NOT NULL
    GROUP BY p.project_id
),

typed_projects AS (
    SELECT
        *,
        CASE
            WHEN n_records = 1 AND n_dob = 0 THEN 1
            WHEN n_records = 1 THEN 2
            WHEN n_sources = 1 AND n_dob = 0 THEN 3
            WHEN n_sources = 1 THEN 4
            WHEN n_dob = 0 THEN 5
            ELSE 6
        END AS type_order,
        non_dob_records || CASE WHEN n_dob > 0 THEN CONCAT(' (+', n_dob, ' DOB)') ELSE '' END AS example
    FROM projects
),

project_types AS (
    SELECT
        type_order,
        COUNT(*) AS projects,
        SUM(n_records + n_dob) AS records,
        ROUND(SUM(units_net)) AS units_net,
        COUNT(*) FILTER (WHERE corrected) AS named_in_corrections_project,
        COUNT(*) FILTER (WHERE has_dob_by_correction) AS with_dob_from_corrections_dob,
        COUNT(*) FILTER (WHERE has_shared_dob) AS with_dob_in_another_project,
        COUNT(*) FILTER (WHERE has_collapsed) AS with_collapsed_record
    FROM typed_projects
    GROUP BY type_order
),

source_mix AS (
    SELECT
        type_order,
        STRING_AGG(CONCAT(sources, ' ', n), ', ' ORDER BY n DESC, sources ASC) AS sources
    FROM (
        SELECT
            type_order,
            sources,
            COUNT(*) AS n
        FROM typed_projects
        GROUP BY type_order, sources
    ) AS by_sources
    GROUP BY type_order
),

-- a stable spread of examples rather than the first few by ID, plus the
-- project with the most records
examples AS (
    SELECT
        type_order,
        STRING_AGG(example, '; ' ORDER BY rn) FILTER (WHERE rn <= 5) AS examples,
        MAX(example) FILTER (WHERE size_rank = 1) AS largest
    FROM (
        SELECT
            type_order,
            example,
            ROW_NUMBER() OVER (PARTITION BY type_order ORDER BY MD5(sort_key)) AS rn,
            ROW_NUMBER() OVER (PARTITION BY type_order ORDER BY n_records + n_dob DESC, sort_key) AS size_rank
        FROM typed_projects
    ) AS ranked
    GROUP BY type_order
),

unmatched_dob AS (
    SELECT
        -1 AS type_order,
        'DOB record matched to no project' AS project_type,
        COUNT(*) AS projects,
        COUNT(*) AS records,
        ROUND(SUM(units_net)) AS units_net,
        'DOB' AS sources,
        STRING_AGG(record_id, '; ' ORDER BY rn) FILTER (WHERE rn <= 5) AS examples
    FROM (
        SELECT
            *,
            ROW_NUMBER() OVER (ORDER BY MD5(record_id)) AS rn
        FROM kpdb
        WHERE project_id IS NULL
    ) AS ranked
),

no_geometry AS (
    SELECT
        0 AS type_order,
        'record with no geometry, dropped from kpdb' AS project_type,
        COUNT(*) AS projects,
        COUNT(*) AS records,
        ROUND(SUM(units_net)) AS units_net,
        STRING_AGG(DISTINCT source, ', ') AS sources,
        STRING_AGG(record_id, '; ' ORDER BY rn) FILTER (WHERE rn <= 5) AS examples
    FROM (
        SELECT
            source,
            units_net,
            record_id::text AS record_id,
            ROW_NUMBER() OVER (ORDER BY MD5(record_id::text)) AS rn
        FROM {{ source('build_tables', 'review_no_geometry') }}
    ) AS ranked
)

SELECT
    t.type_order,
    CASE t.type_order
        WHEN 1 THEN 'one record'
        WHEN 2 THEN 'one record + DOB'
        WHEN 3 THEN 'several records, one source'
        WHEN 4 THEN 'several records, one source + DOB'
        WHEN 5 THEN 'several sources'
        WHEN 6 THEN 'several sources + DOB'
    END AS project_type,
    t.projects,
    t.records,
    t.units_net,
    t.named_in_corrections_project,
    t.with_dob_from_corrections_dob,
    t.with_dob_in_another_project,
    t.with_collapsed_record,
    s.sources,
    e.examples,
    e.largest
FROM project_types AS t
INNER JOIN source_mix AS s ON t.type_order = s.type_order
INNER JOIN examples AS e ON t.type_order = e.type_order
UNION ALL
SELECT
    type_order,
    project_type,
    projects,
    records,
    units_net,
    NULL AS named_in_corrections_project,
    NULL AS with_dob_from_corrections_dob,
    NULL AS with_dob_in_another_project,
    NULL AS with_collapsed_record,
    sources,
    examples,
    NULL AS largest
FROM unmatched_dob
UNION ALL
SELECT
    type_order,
    project_type,
    projects,
    records,
    units_net,
    NULL AS named_in_corrections_project,
    NULL AS with_dob_from_corrections_dob,
    NULL AS with_dob_in_another_project,
    NULL AS with_collapsed_record,
    sources,
    examples,
    NULL AS largest
FROM no_geometry
ORDER BY type_order

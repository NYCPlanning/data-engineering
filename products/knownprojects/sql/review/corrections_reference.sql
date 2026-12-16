{{ config(materialized='table', tags=['review']) }}

-- One row per correction, saying whether it took effect in kpdb and, if not,
-- why. corrections_main reports what apply_correction did. The other files
-- don't go through that procedure, so their rows check the outcome instead:
-- did the record end up where the correction says it should?

WITH kpdb AS (
    SELECT DISTINCT
        record_id,
        source,
        -- a record outside any multi-record project has no project_id, so it's
        -- a project of one
        COALESCE(project_id::text, 'record ' || record_id) AS group_id
    FROM {{ ref('kpdb') }}
),

non_dob AS (
    SELECT
        record_id,
        group_id
    FROM kpdb
    WHERE source != 'DOB'
),

non_dob_members AS (
    SELECT
        group_id,
        ARRAY_AGG(record_id::text) AS members
    FROM non_dob
    GROUP BY group_id
),

-- corrections_main

main AS (
    SELECT
        m.*,
        m.record_id IN (SELECT record_id FROM kpdb) AS in_kpdb,
        applied.record_id IS NOT NULL AS was_applied,
        not_applied.record_id IS NOT NULL AS was_not_applied,
        COALESCE(applied.current_value, not_applied.current_value) AS value_before
    FROM {{ source('corrections', 'corrections_main') }} AS m
    -- apply_correction runs once per table it corrects, so a row can land in
    -- both of these. Applied in any pass counts.
    LEFT JOIN {{ source('build_tables', 'corrections_applied') }} AS applied
        ON
            m.record_id = applied.record_id
            AND m.field = applied.field
            AND m.old_value IS NOT DISTINCT FROM applied.old_value
            AND m.new_value IS NOT DISTINCT FROM applied.new_value
    LEFT JOIN {{ source('build_tables', 'corrections_not_applied') }} AS not_applied
        ON
            m.record_id = not_applied.record_id
            AND m.field = not_applied.field
            AND m.old_value IS NOT DISTINCT FROM not_applied.old_value
            AND m.new_value IS NOT DISTINCT FROM not_applied.new_value
),

main_reference AS (
    SELECT
        'corrections_main' AS correction_file,
        record_id,
        CASE
            WHEN field = 'remove' THEN 'remove'
            ELSE CONCAT(field, ': ', COALESCE(old_value, '(blank)'), ' -> ', COALESCE(new_value, '(blank)'))
        END AS correction,
        field,
        old_value,
        new_value,
        CASE
            WHEN field = 'remove' THEN NOT in_kpdb
            -- a blank old_value matches a record that isn't there, so
            -- apply_correction reports these as applied
            WHEN NOT in_kpdb THEN FALSE
            ELSE was_applied
        END AS applied,
        CASE
            WHEN field = 'remove' AND in_kpdb THEN 'still in kpdb'
            WHEN field = 'remove' THEN NULL
            WHEN NOT in_kpdb THEN 'record not in kpdb'
            WHEN was_applied THEN NULL
            WHEN was_not_applied THEN 'old_value does not match'
            ELSE 'field not correctable'
        END AS reason,
        value_before,
        in_kpdb,
        editor,
        date,
        notes
    FROM main
),

-- corrections_project

project_corrections AS (
    SELECT
        file_row AS correction_row,
        LOWER(TRIM(action)) AS action,
        NULLIF(TRIM(record_id_match), '') AS record_id_match,
        STRING_TO_ARRAY(REGEXP_REPLACE(record_id, '\s', '', 'g'), ',') AS listed
    FROM {{ source('corrections', 'corrections_project') }}
),

-- "its own project" still lets in records that other rows move into it
expected_members AS (
    SELECT
        c.correction_row,
        c.listed
        || COALESCE(ARRAY_AGG(moved_in.record_id) FILTER (WHERE moved_in.record_id IS NOT NULL), '{}')
            AS expected
    FROM project_corrections AS c
    LEFT JOIN project_corrections AS other ON other.record_id_match = ANY(c.listed)
    LEFT JOIN LATERAL UNNEST(other.listed) AS moved_in (record_id) ON TRUE
    GROUP BY c.correction_row, c.listed
),

project_status AS (
    SELECT
        c.correction_row,
        c.action,
        c.record_id_match,
        c.listed,
        listed_record.record_id,
        record_group.group_id,
        match_group.group_id AS match_group_id,
        members.members <@ expected_members.expected AS project_only_has_expected
    FROM project_corrections AS c
    INNER JOIN expected_members ON c.correction_row = expected_members.correction_row
    CROSS JOIN LATERAL UNNEST(c.listed) AS listed_record (record_id)
    LEFT JOIN non_dob AS record_group ON listed_record.record_id = record_group.record_id
    LEFT JOIN non_dob AS match_group ON c.record_id_match = match_group.record_id
    LEFT JOIN non_dob_members AS members ON record_group.group_id = members.group_id
),

listed_projects AS (
    SELECT
        correction_row,
        COUNT(DISTINCT group_id) AS n_listed_projects
    FROM project_status
    GROUP BY correction_row
),

project_reference AS (
    SELECT
        'corrections_project' AS correction_file,
        record_id,
        CASE
            WHEN record_id_match IS NULL THEN CONCAT(action, ' to its own project')
            ELSE CONCAT(action, ' with ', record_id_match)
        END AS correction,
        NULL AS field,
        NULL AS old_value,
        NULL AS new_value,
        CASE
            WHEN group_id IS NULL THEN FALSE
            WHEN action NOT IN ('reassign', 'combine') THEN FALSE
            WHEN record_id_match IS NOT NULL THEN COALESCE(group_id = match_group_id, FALSE)
            WHEN action = 'combine' THEN FALSE
            ELSE project_only_has_expected AND n_listed_projects = 1
        END AS applied,
        CASE
            WHEN group_id IS NULL THEN 'record not in kpdb'
            WHEN action NOT IN ('reassign', 'combine') THEN 'unknown action'
            WHEN record_id_match IS NOT NULL AND match_group_id IS NULL THEN 'match record not in kpdb'
            WHEN record_id_match IS NOT NULL AND group_id != match_group_id THEN 'not in match project'
            WHEN record_id_match IS NOT NULL THEN NULL
            WHEN action = 'combine' THEN 'no match record'
            WHEN NOT project_only_has_expected THEN 'project has other records'
            WHEN n_listed_projects > 1 THEN 'split from other listed records'
        END AS reason,
        NULL AS value_before,
        group_id IS NOT NULL AS in_kpdb,
        NULL AS editor,
        NULL AS date,
        NULL AS notes
    FROM project_status
    INNER JOIN listed_projects ON project_status.correction_row = listed_projects.correction_row
),

-- corrections_dob

dob_status AS (
    SELECT
        c.record_id_dob,
        c.record_id AS record_id_match,
        LOWER(TRIM(c.action)) AS action,
        c.record_id_dob IN (SELECT record_id FROM kpdb) AS in_kpdb,
        match_group.group_id AS match_group_id,
        -- a DOB record can be in more than one project, so check them all
        EXISTS(
            SELECT FROM kpdb
            WHERE
                kpdb.record_id = c.record_id_dob
                AND kpdb.group_id = match_group.group_id
        ) AS in_match_project
    FROM {{ source('corrections', 'corrections_dob_match') }} AS c
    LEFT JOIN non_dob AS match_group ON c.record_id = match_group.record_id
),

dob_reference AS (
    SELECT
        'corrections_dob' AS correction_file,
        record_id_dob AS record_id,
        CONCAT(action, ' match with ', record_id_match) AS correction,
        NULL AS field,
        NULL AS old_value,
        NULL AS new_value,
        CASE
            WHEN NOT in_kpdb OR match_group_id IS NULL THEN FALSE
            WHEN action = 'add' THEN in_match_project
            WHEN action = 'remove' THEN NOT in_match_project
            ELSE FALSE
        END AS applied,
        CASE
            WHEN NOT in_kpdb THEN 'record not in kpdb'
            WHEN match_group_id IS NULL THEN 'match record not in kpdb'
            WHEN action = 'add' AND NOT in_match_project THEN 'not in match project'
            WHEN action = 'remove' AND in_match_project THEN 'still in match project'
            WHEN action NOT IN ('add', 'remove') THEN 'unknown action'
        END AS reason,
        NULL AS value_before,
        in_kpdb,
        NULL AS editor,
        NULL AS date,
        NULL AS notes
    FROM dob_status
),

-- zap_record_ids

zap_status AS (
    SELECT
        z.record_id,
        z.record_id IN (
            SELECT record_id FROM kpdb
            WHERE source = 'DCP Application'
        ) AS in_kpdb,
        z.record_id IN (
            SELECT project_id FROM {{ source('recipe_sources', 'dcp_projects') }}
        ) AS in_zap,
        z.record_id IN (
            SELECT record_id FROM {{ source('corrections', 'corrections_main') }}
            WHERE field = 'remove'
        ) AS removed_by_correction,
        z.record_id IN (
            SELECT record_id FROM {{ source('build_tables', 'review_no_geometry') }}
            WHERE source = 'DCP Application'
        ) AS no_geometry
    FROM (
        SELECT DISTINCT record_id FROM {{ source('corrections', 'zap_record_ids') }}
    ) AS z
),

zap_reference AS (
    SELECT
        'zap_record_ids' AS correction_file,
        record_id,
        'include' AS correction,
        NULL AS field,
        NULL AS old_value,
        NULL AS new_value,
        in_kpdb AS applied,
        CASE
            WHEN in_kpdb THEN NULL
            WHEN NOT in_zap THEN 'not in ZAP'
            WHEN removed_by_correction THEN 'removed by correction'
            WHEN no_geometry THEN 'no geometry'
            ELSE 'other'
        END AS reason,
        NULL AS value_before,
        in_kpdb,
        NULL AS editor,
        NULL AS date,
        NULL AS notes
    FROM zap_status
),

all_references AS (
    SELECT * FROM main_reference
    UNION ALL
    SELECT * FROM project_reference
    UNION ALL
    SELECT * FROM dob_reference
    UNION ALL
    SELECT * FROM zap_reference
)

SELECT
    correction_file,
    record_id,
    correction,
    field,
    old_value,
    new_value,
    applied,
    CASE
        WHEN
            reason = 'record not in kpdb'
            AND record_id IN (SELECT record_id FROM {{ source('build_tables', 'review_no_geometry') }})
            THEN 'no geometry'
        ELSE reason
    END AS reason,
    value_before,
    in_kpdb,
    editor,
    date,
    notes
FROM all_references

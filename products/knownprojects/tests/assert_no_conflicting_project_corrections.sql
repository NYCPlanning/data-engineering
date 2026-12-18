{{ config(tags=['review'], severity='warn') }}

-- Warn when corrections_project names a record in rows that ask for different
-- things, like "reassign with A" and "reassign to its own project". Only one
-- of them can hold: correct_projects.sql applies every reassign, then every
-- combine, each in file order, so the last of them wins and the rest are
-- silently undone. corrections_reference shows which ones lost.
--
-- Warns rather than blocks: the Housing team has to decide which row is right.

WITH listed AS (
    SELECT
        listed_record.record_id,
        c.file_row,
        CONCAT(LOWER(TRIM(c.action)), ' ', COALESCE(c.record_id_match, '(own project)'), ' [', c.record_id, ']')
            AS correction
    FROM {{ source('corrections', 'corrections_project') }} AS c
    CROSS JOIN
        LATERAL
        UNNEST(STRING_TO_ARRAY(REGEXP_REPLACE(c.record_id, '\s', '', 'g'), ',')) AS listed_record (record_id)
)

SELECT
    record_id,
    STRING_AGG(correction, '; ' ORDER BY file_row) AS corrections
FROM listed
GROUP BY record_id
-- identical rows repeat the same request, so they don't conflict
HAVING COUNT(DISTINCT correction) > 1

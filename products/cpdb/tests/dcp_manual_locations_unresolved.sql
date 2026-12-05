-- hand-assigned locations that match no building, tax lot, or park, for projects still in the
-- plan. The project silently falls back to its next candidate. Fix the row's bin, bbl, or
-- gispropnum, or remove it.
{{ config(severity='warn') }}

SELECT m.*
FROM {{ ref('dcp_manual_locations') }} AS m
LEFT JOIN {{ ref('int__project_geom_candidates') }} AS c
    ON m.maprojid = c.maprojid AND c.candidate = 'dcp_manual_locations'
WHERE
    m.maprojid IN (SELECT maprojid FROM {{ ref('int__ccp_projects') }})
    AND c.maprojid IS NULL

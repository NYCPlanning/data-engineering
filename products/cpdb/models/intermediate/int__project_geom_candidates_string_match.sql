-- geometries found by matching a project's description against park and facility names.
-- Each match is limited to some agencies, and each takes one geometry per project.
WITH projects AS (
    SELECT
        maprojid,
        magency,
        magencyacro,
        projectid,
        description,
        -- DPR project IDs like P-405... carry the park's borough in their first digit, in the
        -- order of gispropnum's borough letters
        CASE SUBSTRING(projectid FROM '^P-([1-5])')
            WHEN '1' THEN 'X'
            WHEN '2' THEN 'B'
            WHEN '3' THEN 'M'
            WHEN '4' THEN 'Q'
            WHEN '5' THEN 'R'
        END AS dpr_borough
    FROM {{ ref('int__ccp_projects') }}
),

-- DPR park ID in the description, like "Q123"
dpr_park_id AS (
    SELECT DISTINCT ON (p.maprojid)
        p.maprojid,
        'dpr_park_id'::text AS candidate,
        'dpr'::text AS geomsource,
        'dpr'::text AS datasource,
        'dpr_parksproperties'::text AS dataname,
        b.wkb_geometry AS geom
    FROM projects AS p
    INNER JOIN {{ ref('stg__dpr_parksproperties') }} AS b
        ON SUBSTRING(p.description FROM '[BMQRX][0-9][0-9][0-9]') = b.gispropnum
    WHERE p.magencyacro = 'DPR'
    ORDER BY p.maprojid ASC, b.gispropnum ASC
),

-- DPR park name in the description, longest name first. Generic names like PARK and PLAZA are
-- skipped, and BRIDGE PARK only counts when nothing else matches. Parks in a different borough
-- than the project ID's are skipped. Several parks share a name, so the largest one wins.
dpr_park_name_like AS (
    SELECT DISTINCT ON (p.magency, p.projectid)
        p.maprojid,
        'dpr_park_name'::text AS candidate,
        b.wkb_geometry AS geom
    FROM projects AS p
    INNER JOIN {{ ref('stg__dpr_parksproperties') }} AS b
        ON UPPER(p.description) LIKE UPPER('%' || b.signname || '%')
    WHERE
        p.magency = '846'
        AND UPPER(b.signname) NOT IN ('PARK', 'PLAZA', 'LOT', 'GARDEN', 'TRIANGLE', 'SITTING AREA')
        AND (p.dpr_borough IS NULL OR LEFT(b.gispropnum, 1) = p.dpr_borough)
    ORDER BY
        p.magency ASC, p.projectid ASC,
        UPPER(b.signname) = 'BRIDGE PARK' ASC,
        LENGTH(b.signname) DESC, b.signname ASC, ST_AREA(b.geom) DESC, b.gispropnum ASC
),

-- a description within 3 edits of a park name, for close spellings
dpr_park_name_close_spelling AS (
    SELECT DISTINCT ON (p.magency, p.projectid)
        p.maprojid,
        'dpr_park_name_close_spelling'::text AS candidate,
        b.wkb_geometry AS geom
    FROM projects AS p
    INNER JOIN {{ ref('stg__dpr_parksproperties') }} AS b
        ON LEVENSHTEIN(UPPER(p.description), UPPER('%' || b.signname || '%')) <= 3
    WHERE
        p.magency = '846'
        AND UPPER(b.signname) NOT IN (
            'PARK', 'PLAZA', 'LOT', 'GARDEN', 'TRIANGLE', 'SITTING AREA', 'BRIDGE PARK'
        )
        AND (p.dpr_borough IS NULL OR LEFT(b.gispropnum, 1) = p.dpr_borough)
    ORDER BY
        p.magency ASC, p.projectid ASC,
        LEVENSHTEIN(UPPER(p.description), UPPER('%' || b.signname || '%')) ASC,
        LENGTH(b.signname) DESC, b.signname ASC, ST_AREA(b.geom) DESC, b.gispropnum ASC
),

dpr_park_name AS (
    SELECT
        maprojid,
        candidate,
        'Algorithm'::text AS geomsource,
        'DPR'::text AS datasource,
        'dpr_parksproperties'::text AS dataname,
        geom
    FROM (
        SELECT * FROM dpr_park_name_like
        UNION ALL
        SELECT * FROM dpr_park_name_close_spelling
    ) AS matches
),

-- facility name in the description, limited to names with at least 3 words that are at one
-- place citywide: one facility, or several on the same tax lot, since FacDB lists a site once
-- per source dataset. BBL 0 is FacDB's placeholder for no lot. Both sides are filtered before
-- the join, which compares every pair.
facilities_unique_names AS (
    SELECT facname
    FROM {{ ref('stg__dcp_facilities') }}
    WHERE facname LIKE '% % %'
    GROUP BY facname
    HAVING
        COUNT(*) = 1
        OR (COUNT(DISTINCT bbl) = 1 AND COUNT(bbl) = COUNT(*) AND MIN(bbl) > 0)
),

facilities_matchable AS (
    SELECT DISTINCT ON (b.facname)
        b.facname,
        UPPER(b.facname) AS facname_upper,
        b.wkb_geometry
    FROM {{ ref('stg__dcp_facilities') }} AS b
    INNER JOIN facilities_unique_names AS u ON b.facname = u.facname
    ORDER BY b.facname ASC, b.uid ASC
),

facility_name_projects AS (
    SELECT
        maprojid,
        UPPER(description) AS description_upper
    FROM projects
    WHERE magency IN (
        '850', '801', '806', '126', '819', '57', '72', '858', '827', '71', '56', '816', '125', '998'
    )
),

facility_name AS (
    SELECT DISTINCT ON (p.maprojid)
        p.maprojid,
        'facility_name'::text AS candidate,
        b.wkb_geometry AS geom
    FROM facility_name_projects AS p
    INNER JOIN facilities_matchable AS b
        ON p.description_upper LIKE '%' || b.facname_upper || '%'
    ORDER BY p.maprojid ASC, LENGTH(b.facname) DESC, b.facname ASC
),

facilities AS (
    SELECT
        maprojid,
        candidate,
        'Facilities database'::text AS geomsource,
        NULL::text AS datasource,
        NULL::text AS dataname,
        geom
    FROM facility_name
)

SELECT * FROM dpr_park_id
UNION ALL
SELECT * FROM dpr_park_name
UNION ALL
SELECT * FROM facilities

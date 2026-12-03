{{
    config(
        tags = ['de_check', 'minor', 'major'],
        meta = {
            'description': '''
				This test checks that lot geometries stay valid when snapped to the default Esri XY tolerance for a feature class in feet (0.003281 ft).
                Vertices closer together than that are treated as the same point in a file geodatabase, so a lot that is valid in PostGIS
                can fail the Esri Check Geometry tool as self-intersecting. Snapping to a grid approximates that check. It is not the Esri tool.
			''',
            'next_steps': '''
				Look at the reasons for the failing lots and at their DTM base lots. Find the build step that leaves near-duplicate vertices
                and fix it there, as dtmmergepolygons.sql does for gaps between condo base lots.
			'''
        }
    )
}}

WITH lots AS (
    SELECT
        bbl,
        geom_2263,
        clipped_2263
    FROM {{ source('build_sources', 'pluto_geom') }}
),

checks AS (
    SELECT
        bbl,
        'geom_2263' AS geom_column,
        ST_ISVALIDREASON(ST_SNAPTOGRID(geom_2263, 0.003281)) AS reason
    FROM lots
    UNION ALL
    SELECT
        bbl,
        'clipped_2263' AS geom_column,
        ST_ISVALIDREASON(ST_SNAPTOGRID(clipped_2263, 0.003281)) AS reason
    FROM lots
)

SELECT *
FROM checks
WHERE reason != 'Valid Geometry'

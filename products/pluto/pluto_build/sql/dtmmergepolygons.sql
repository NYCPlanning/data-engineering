--copy condo table from source DOF
DROP TABLE IF EXISTS pluto_dtm;
CREATE TABLE pluto_dtm AS (
    SELECT * FROM stg__dof_dtm
);
ALTER TABLE pluto_dtm ADD COLUMN primebbl text;

-- Set the prime bbl as the billing bbl for condo lots
-- using the pluto condo table
UPDATE pluto_dtm
SET primebbl = condo_billing_bbl
FROM pluto_condo
WHERE
    bbl = condo_base_bbl
    AND condo_billing_bbl IS NOT NULL;

-- create merged geometries for condo records
-- base lots can have hairline gaps between them, which leave slivers in the
-- union that Esri reads as self-intersections. ST_CoverageClean snaps across
-- gaps up to 3e-8 degrees (about 0.01 ft) before merging. It returns SRID 0,
-- which the PostGIS docs don't mention, so 4326 is set again
DROP TABLE IF EXISTS pluto_dtm_condosmerged;
CREATE TABLE pluto_dtm_condosmerged AS (
    WITH cleaned AS (
        SELECT
            primebbl,
            ST_SETSRID(
                ST_COVERAGECLEAN(geom, 3e-8, 3e-8) OVER (PARTITION BY primebbl),
                4326
            ) AS geom
        FROM pluto_dtm
        WHERE primebbl IS NOT NULL
    )

    SELECT
        primebbl,
        ST_UNION(geom) AS geom
    FROM cleaned
    GROUP BY primebbl
);
-- create merged geometries for non-condo records
DROP TABLE IF EXISTS pluto_dtm_noncondosmerged;
CREATE TABLE pluto_dtm_noncondosmerged AS (
    SELECT
        bbl,
        ST_UNION(ST_MAKEVALID(geom)) AS geom
    FROM pluto_dtm
    WHERE
        bbl IS NOT NULL
        AND primebbl IS NULL
    -- AND st_isvalidreason(geom) <> 'IllegalArgumentException: Invalid number of points in LinearRing found 3 - must be 0 or >= 4'
    GROUP BY bbl
);
-- merge condo and non condo records into one table
DROP TABLE IF EXISTS pluto_dtm;
CREATE TABLE pluto_dtm AS (
    SELECT
        primebbl AS bbl,
        'Y' AS condo,
        geom
    FROM pluto_dtm_condosmerged
    UNION ALL
    SELECT
        bbl,
        NULL AS condo,
        geom
    FROM pluto_dtm_noncondosmerged
);
-- merge condo and non condo records into one table
DROP TABLE IF EXISTS pluto_dtm_condosmerged;
DROP TABLE IF EXISTS pluto_dtm_noncondosmerged;

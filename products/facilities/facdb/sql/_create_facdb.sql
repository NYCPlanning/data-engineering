DROP TABLE IF EXISTS facdb;
SELECT
    TRIM(UPPER(facdb_base.facname)) AS facname,
    facdb_address.addressnum,
    facdb_address.streetname,
    facdb_address.address,
    facdb_boro.city,
    facdb_boro.zipcode,
    facdb_boro.boro,
    facdb_boro.borocode,
    (CASE
        -- An agency's own BIN, when it's a real building
        WHEN
            facdb_base.source IN (SELECT source FROM agency_facility_lists)
            AND facdb_base.geo_bn -> 'result' ->> 'geo_grc' IN ('00', '01')
            THEN facdb_base.bin
        ELSE facdb_spatial.bin
    END)::integer AS bin,
    facdb_spatial.bbl::bigint AS bbl,
    facdb_spatial.commboard AS cd,
    facdb_spatial.nta2010,
    facdb_spatial.nta2020,
    facdb_spatial.council,
    facdb_spatial.schooldist,
    facdb_spatial.policeprct,
    facdb_spatial.ct2010,
    facdb_spatial.ct2020,
    TRIM(UPPER(REGEXP_REPLACE(facdb_base.factype, '\s+', ' ', 'g'))) AS factype,
    UPPER(facdb_classification.facsubgrp) AS facsubgrp,
    UPPER(facdb_classification.facgroup) AS facgroup,
    UPPER(facdb_classification.facdomain) AS facdomain,
    facdb_classification.servarea,
    facdb_agency.opname,
    facdb_agency.opabbrev,
    facdb_agency.optype,
    facdb_agency.oplevel,
    facdb_agency.overagency,
    facdb_agency.overabbrev,
    facdb_agency.overlevel,
    facdb_base.capacity,
    facdb_base.captype,
    facdb_geom.latitude,
    facdb_geom.longitude,
    facdb_geom.x AS xcoord,
    facdb_geom.y AS ycoord,
    facdb_base.source AS datasource,
    facdb_base.uid,
    facdb_geom.geom
INTO facdb
FROM facdb_base
LEFT JOIN facdb_spatial ON facdb_base.uid = facdb_spatial.uid
LEFT JOIN facdb_boro ON facdb_base.uid = facdb_boro.uid
LEFT JOIN facdb_address ON facdb_base.uid = facdb_address.uid
LEFT JOIN facdb_classification ON facdb_base.uid = facdb_classification.uid
LEFT JOIN facdb_agency ON facdb_base.uid = facdb_agency.uid
LEFT JOIN facdb_geom ON facdb_base.uid = facdb_geom.uid;

-- Remove records where field = 'remove' in manual_corrections
INSERT INTO corrections_applied (uid, field)
(SELECT
    uid,
    'remove' AS field
FROM manual_corrections
WHERE field = 'remove' AND uid IN (SELECT uid FROM facdb));

INSERT INTO corrections_not_applied (uid, field)
(SELECT
    uid,
    'remove' AS field
FROM manual_corrections
WHERE field = 'remove' AND uid NOT IN (SELECT uid FROM facdb));

DELETE FROM facdb
WHERE uid IN (
    SELECT uid FROM corrections_applied
    WHERE field = 'remove'
);

-- Corrections to a source's own columns were applied before geocoding, so skip
-- them here even when FacDB has a column of the same name. A row with no new_value
-- is an open question, not a correction.
DROP TABLE IF EXISTS facdb_corrections;
SELECT manual_corrections.*
INTO facdb_corrections
FROM manual_corrections
LEFT JOIN facdb_base ON manual_corrections.uid = facdb_base.uid
WHERE COALESCE(manual_corrections.new_value, '') != '' AND NOT EXISTS (
    SELECT 1 FROM information_schema.columns
    WHERE
        table_schema = :'build_schema'
        AND table_name = facdb_base.source
        AND column_name = manual_corrections.field
);

CALL APPLY_CORRECTION(:'build_schema', 'facdb', 'facdb_corrections');

-- Corrections to a source's own columns that no longer matched the source's value.
-- The pipelines record them in each source table's corrections_not_applied column.
DROP TABLE IF EXISTS sources_with_corrections_column;
CREATE TEMP TABLE sources_with_corrections_column AS
SELECT table_name AS source
FROM information_schema.columns
WHERE
    table_schema = :'build_schema'
    AND column_name = 'corrections_not_applied'
    AND table_name IN (SELECT DISTINCT source FROM facdb_base);

DO $$
DECLARE
    _source text;
BEGIN
    FOR _source IN SELECT source FROM sources_with_corrections_column LOOP
        EXECUTE format($n$
            INSERT INTO corrections_not_applied
            SELECT s.uid, stale.key, stale.value, c.old_value, c.new_value
            FROM %I AS s
            CROSS JOIN LATERAL json_each_text(s.corrections_not_applied::json) AS stale
            INNER JOIN manual_corrections AS c ON s.uid = c.uid AND stale.key = c.field
            WHERE s.corrections_not_applied IS NOT null
        $n$, _source);
    END LOOP;
END
$$;

--Add mapped column to dcp_facilities_with_unmapped
ALTER TABLE dcp_facilities_with_unmapped ADD COLUMN IF NOT EXISTS mapped boolean;
UPDATE dcp_facilities_with_unmapped
SET mapped = (latitude != 0 AND longitude != 0);

-- QC consistency in operator information
DROP TABLE IF EXISTS qc_operator;
WITH
new AS (
    SELECT
        opabbrev,
        opname,
        optype,
        datasource,
        count(*) AS count_new
    FROM facdb
    GROUP BY opabbrev, opname, optype, datasource
),
old AS (
    SELECT
        opabbrev,
        opname,
        optype,
        datasource,
        count(*) AS count_old
    FROM dcp_facilities_with_unmapped
    GROUP BY opabbrev, opname, optype, datasource
)
SELECT
    coalesce(a.opabbrev, b.opabbrev) AS opabbrev,
    coalesce(a.opname, b.opname) AS opname,
    coalesce(a.optype, b.optype) AS optype,
    coalesce(a.datasource, b.datasource) AS datasource,
    b.count_old,
    a.count_new,
    a.count_new - b.count_old AS diff,
    abs(a.count_new - b.count_old) AS diff_abs,
    abs(a.count_new - b.count_old)::numeric * 100 / b.count_old AS diff_abs_pct
INTO qc_operator
FROM new AS a INNER JOIN old AS b
    ON
        a.opabbrev = b.opabbrev
        AND a.opname = b.opname
        AND a.optype = b.optype
        AND a.datasource = b.datasource;

-- QC consistency in oversight information
DROP TABLE IF EXISTS qc_oversight;
WITH
new AS (
    SELECT
        overabbrev,
        overagency,
        overlevel,
        datasource,
        count(*) AS count_new
    FROM facdb
    GROUP BY overabbrev, overagency, overlevel, datasource
),
old AS (
    SELECT
        overabbrev,
        overagency,
        overlevel,
        datasource,
        count(*) AS count_old
    FROM dcp_facilities_with_unmapped
    GROUP BY overabbrev, overagency, overlevel, datasource
)
SELECT
    coalesce(a.overabbrev, b.overabbrev) AS overabbrev,
    coalesce(a.overagency, b.overagency) AS overagency,
    coalesce(a.overlevel, b.overlevel) AS optype,
    coalesce(a.datasource, b.datasource) AS datasource,
    b.count_old,
    a.count_new,
    a.count_new - b.count_old AS diff,
    abs(a.count_new - b.count_old) AS diff_abs,
    abs(a.count_new - b.count_old)::numeric * 100 / b.count_old AS diff_abs_pct
INTO qc_oversight
FROM new AS a
INNER JOIN old AS b
    ON
        a.overabbrev = b.overabbrev
        AND a.overagency = b.overagency
        AND a.overlevel = b.overlevel
        AND a.datasource = b.datasource;

-- QC consistency in grouping information
DROP TABLE IF EXISTS qc_classification;
WITH
new AS (
    SELECT
        facdomain,
        facgroup,
        facsubgrp,
        servarea,
        count(*) AS count_new
    FROM facdb
    GROUP BY facdomain, facgroup, facsubgrp, servarea
),
old AS (
    SELECT
        facdomain,
        facgroup,
        facsubgrp,
        servarea,
        count(*) AS count_old
    FROM dcp_facilities_with_unmapped
    GROUP BY facdomain, facgroup, facsubgrp, servarea
)
SELECT
    coalesce(a.facdomain, b.facdomain) AS facdomain,
    coalesce(a.facgroup, b.facgroup) AS facgroup,
    coalesce(a.facsubgrp, b.facsubgrp) AS facsubgrp,
    cls.priority_label AS priority,
    coalesce(a.servarea, b.servarea) AS servarea,
    b.count_old,
    a.count_new,
    a.count_new - b.count_old AS diff,
    abs(a.count_new - b.count_old) AS diff_abs,
    abs(a.count_new - b.count_old)::numeric * 100 / b.count_old AS diff_abs_pct
INTO qc_classification
FROM new AS a
INNER JOIN old AS b
    ON
        a.facdomain = b.facdomain
        AND a.facgroup = b.facgroup
        AND a.facsubgrp = b.facsubgrp
        AND a.servarea = b.servarea
LEFT JOIN lookup_classification AS cls ON upper(cls.facsubgrp) = a.facsubgrp
ORDER BY abs(a.count_new - b.count_old) / b.count_old DESC;

-- make sure capcaity types are consistent
DROP TABLE IF EXISTS qc_captype;
WITH
new AS (
    SELECT
        facsubgrp,
        captype,
        sum(capacity::numeric)::integer AS sum_new
    FROM facdb
    GROUP BY facsubgrp, captype
),
old AS (
    SELECT
        facsubgrp,
        captype,
        sum(capacity) AS sum_old
    FROM dcp_facilities_with_unmapped
    GROUP BY facsubgrp, captype
)
SELECT
    a.facsubgrp,
    a.captype,
    b.sum_old,
    a.sum_new,
    a.sum_new - b.sum_old AS diff,
    abs(a.sum_new - b.sum_old) AS diff_abs,
    abs(a.sum_new - b.sum_old)::numeric * 100 / b.sum_old AS diff_abs_pct
INTO qc_captype
FROM new AS a
INNER JOIN old AS b
    ON a.captype = b.captype AND a.facsubgrp = b.facsubgrp;

INSERT INTO qc_captype
SELECT
    'ALL' AS facsubgrp,
    captype,
    sum(sum_old) AS sum_old,
    sum(sum_new) AS sum_new,
    sum(diff) AS diff,
    abs(sum(diff)) AS diff_abs,
    abs(sum(diff))::numeric * 100 / sum(sum_old) AS diff_abs_pct
FROM qc_captype
GROUP BY captype;

DROP TABLE IF EXISTS qc_mapped;
WITH
geom_new AS (
    SELECT
        facdomain,
        facgroup,
        facsubgrp,
        factype,
        datasource,
        count(*) AS count_new,
        sum((geom IS NOT null)::integer) AS with_geom_new
    FROM facdb
    GROUP BY facdomain, facgroup, facsubgrp, factype, datasource
),
geom_old AS (
    SELECT
        facdomain,
        facgroup,
        facsubgrp,
        factype,
        datasource,
        count(*) AS count_old,
        count(*) FILTER (WHERE mapped = true) AS with_geom_old
    FROM dcp_facilities_with_unmapped
    GROUP BY facdomain, facgroup, facsubgrp, factype, datasource
)
SELECT
    coalesce(a.facdomain, b.facdomain) AS facdomain,
    coalesce(a.facgroup, b.facgroup) AS facgroup,
    coalesce(a.facsubgrp, b.facsubgrp) AS facsubgrp,
    cls.priority_label AS priority,
    coalesce(a.factype, b.factype) AS factype,
    coalesce(a.datasource, b.datasource) AS datasource,
    coalesce(b.count_old, 0) AS count_old,
    coalesce(a.count_new, 0) AS count_new,
    coalesce(a.with_geom_new, 0) AS with_geom_new,
    coalesce(b.with_geom_old, 0) AS with_geom_old
INTO qc_mapped
FROM geom_new AS a
FULL JOIN geom_old AS b
    ON
        a.facdomain = b.facdomain
        AND a.facgroup = b.facgroup
        AND a.facsubgrp = b.facsubgrp
        AND a.factype = b.factype
        AND a.datasource = b.datasource
LEFT JOIN lookup_classification AS cls
    ON upper(cls.facsubgrp) = coalesce(a.facsubgrp, b.facsubgrp);

-- report Change in distribution of number of records by fac subgroup / group / domain between current and previous version
DROP TABLE IF EXISTS qc_diff;
WITH new AS (
    SELECT
        facdomain,
        facgroup,
        facsubgrp,
        factype,
        datasource,
        coalesce(count(*), 0) AS count_new
    FROM facdb
    GROUP BY facdomain, facgroup, facsubgrp, factype, datasource
), old AS (
    SELECT
        facdomain,
        facgroup,
        facsubgrp,
        factype,
        datasource,
        coalesce(count(*), 0) AS count_old
    FROM dcp_facilities_with_unmapped
    GROUP BY facdomain, facgroup, facsubgrp, factype, datasource
)
SELECT
    coalesce(old.facdomain, new.facdomain) AS facdomain,
    coalesce(old.facgroup, new.facgroup) AS facgroup,
    coalesce(old.facsubgrp, new.facsubgrp) AS facsubgrp,
    cls.priority_label AS priority,
    coalesce(old.factype, new.factype) AS factype,
    coalesce(old.datasource, new.datasource) AS datasource,
    coalesce(count_old, 0) AS count_old,
    coalesce(count_new, 0) AS count_new,
    coalesce(count_new, 0) - coalesce(count_old, 0) AS diff,
    abs(coalesce(count_new, 0) - coalesce(count_old, 0)) AS diff_abs,
    abs(coalesce(count_new, 0) - count_old)::numeric * 100 / count_old AS diff_abs_pct
INTO qc_diff
FROM old FULL JOIN new
    ON
        old.facdomain = new.facdomain
        AND old.facgroup = new.facgroup
        AND old.facsubgrp = new.facsubgrp
        AND old.factype = new.factype
        AND old.datasource = new.datasource
LEFT JOIN lookup_classification AS cls
    ON upper(cls.facsubgrp) = coalesce(old.facsubgrp, new.facsubgrp)
ORDER BY facdomain, facgroup, facsubgrp, factype;

-- QC Number of records source vs facdb
DROP TABLE IF EXISTS qc_recordcounts;
SELECT
    a.datasource,
    a.raw_record_counts,
    b.final_record_counts,
    a.raw_record_counts - b.final_record_counts AS diff
INTO qc_recordcounts
FROM (
    SELECT
        source AS datasource,
        count(*) AS raw_record_counts
    FROM facdb_base
    GROUP BY source
) AS a LEFT JOIN (
    SELECT
        datasource,
        count(*) AS final_record_counts
    FROM facdb
    GROUP BY datasource
) AS b ON a.datasource = b.datasource
ORDER BY diff DESC;

-- QC on bins by subgroup
DROP TABLE IF EXISTS qc_subgrpbins;
SELECT
    facsubgrp,
    count(*) AS count_total,
    count(DISTINCT bin) AS count_distinct_bin,
    count(*) FILTER (WHERE bin IS NOT null) - count(DISTINCT bin) AS count_repeat_bin,
    count(*) FILTER (WHERE bin IS null) AS count_null_bin,
    count(*) FILTER (WHERE bin::text LIKE '%000000') AS count_million_bin,
    count(*) FILTER (WHERE geom IS null) AS count_wo_geom
INTO qc_subgrpbins
FROM facdb
GROUP BY facsubgrp
ORDER BY count_repeat_bin DESC;

-- Agency BINs and BBLs that disagree with PLUTO or the address. FacDB places these
-- records by the agency's identifiers. old_value is the agency's own value, which a
-- correction to a source column has to match.
DROP TABLE IF EXISTS agency_bin_bbl_conflicts;
WITH agency_lists AS (
    SELECT
        uid,
        source,
        facname,
        address,
        bin,
        bbl,
        bbl_listed,
        ownership_status = 'City Owned' AS city_owned,
        geo_bn,
        geo_1b_address
    FROM dsny_facilities
    WHERE facility_type != 'Retaining Wall'
    UNION ALL
    SELECT
        uid,
        source,
        asset_name AS facname,
        address1 AS address,
        bin,
        bbl,
        bbl_listed,
        agency_aims != 'LEASED' AS city_owned,
        geo_bn,
        geo_1b_address
    FROM dohmh_facilities
    UNION ALL
    SELECT
        uid,
        source,
        site_name AS facname,
        address,
        bin,
        bbl,
        bbl_listed,
        coalesce(lease_status, '') NOT IN ('LEASE', 'LICENSE') AS city_owned,
        geo_bn,
        geo_1b_address
    FROM dot_facilities
    -- DOT gives bridge houses no BBL or street address
    WHERE site_type != 'Bridge House'
    UNION ALL
    SELECT
        uid,
        source,
        asset_name AS facname,
        address1 AS address,
        bin,
        bbl,
        bbl_listed,
        true AS city_owned,
        geo_bn,
        geo_1b_address
    FROM hra_facilities
    -- Confidential sites stay out of every export
    WHERE NOT confidential::boolean
    UNION ALL
    SELECT
        uid,
        source,
        coalesce(facility_name, building_use) AS facname,
        street_address AS address,
        bin,
        bbl,
        bbl_listed,
        coalesce(ownership = 'City Owned', section = 'dcas') AS city_owned,
        geo_bn,
        geo_1b_address
    FROM acs_facilities
    UNION ALL
    SELECT
        uid,
        source,
        asset_name AS facname,
        address,
        bin,
        bbl,
        bbl_listed,
        coalesce(ownership_type, '') != 'leased' AS city_owned,
        -- AIMS's geocodes load as text, where the other lists' load as json
        geo_bn::json,
        geo_1b_address
    FROM omb_aims_buildings
),

agency AS (
    SELECT
        uid,
        source AS datasource,
        facname,
        address,
        bin,
        bbl,
        bbl_listed,
        city_owned,
        geo_bn::json -> 'result' ->> 'geo_grc' IN ('00', '01') AS bin_found,
        nullif(geo_1b_address::json -> 'result' ->> 'geo_bbl', '') AS address_bbl,
        -- Geosupport gives a lot without buildings a placeholder BIN like 1000000
        nullif(
            regexp_replace(geo_1b_address::json -> 'result' ->> 'geo_bin', '^[1-5]0{6}$', ''),
            ''
        ) AS address_bin
    FROM agency_lists
    WHERE uid NOT IN (
        SELECT uid FROM manual_corrections
        WHERE field = 'remove'
    )
),

checked AS (
    SELECT
        agency.*,
        pluto.address AS pluto_address,
        pluto.ownername AS pluto_owner,
        CASE WHEN agency.bin IS NOT null AND NOT agency.bin_found THEN 'BIN not found' END AS bin_issues,
        concat_ws(
            '; ',
            CASE
                WHEN agency.bbl IS null AND agency.bbl_listed ~ '\d{10}' THEN 'several BBLs, none confirmed'
                WHEN agency.bbl IS null THEN 'no BBL'
            END,
            CASE WHEN agency.bbl IS NOT null AND pluto.bbl IS null THEN 'BBL not in PLUTO' END,
            CASE
                WHEN agency.address_bbl IS NOT null AND agency.address_bbl != agency.bbl
                    THEN 'address is on another lot'
            END,
            CASE
                WHEN
                    agency.city_owned
                    AND coalesce(pluto.ownertype, '') NOT IN ('C', 'O', 'M', 'X')
                    AND pluto.bbl IS NOT null
                    THEN 'PLUTO owner is not public'
            END
        ) AS bbl_issues
    FROM agency
    LEFT JOIN dcp_mappluto_wi AS pluto ON pluto.bbl::bigint::text = agency.bbl
)

SELECT
    checked.uid,
    corrections.field,
    corrections.old_value,
    null::text AS new_value,
    null::text AS note,
    corrections.issues,
    checked.datasource,
    checked.facname,
    checked.address,
    checked.bin,
    checked.bbl,
    checked.address_bin,
    checked.address_bbl,
    checked.pluto_address,
    checked.pluto_owner
INTO agency_bin_bbl_conflicts
FROM checked
CROSS JOIN
    LATERAL (
        VALUES
        ('bin', checked.bin::text, checked.bin_issues),
        ('bbl', checked.bbl_listed::text, nullif(checked.bbl_issues, ''))
    ) AS corrections (field, old_value, issues)
WHERE corrections.issues IS NOT null
ORDER BY checked.datasource, checked.facname, checked.uid, corrections.field;

-- The review file: every manual correction with its status, plus the conflicts above
-- that no correction covers yet. A reviewer edits it and sends all of it back, and its
-- uid, field, old_value, new_value, and note columns replace manual_corrections.csv.
DROP TABLE IF EXISTS review_corrections;
WITH corrections AS (
    SELECT
        c.*,
        n.pre_corr_value AS current_value,
        CASE
            WHEN coalesce(c.new_value, '') = '' AND c.field != 'remove' THEN 'open'
            WHEN NOT EXISTS (
                SELECT 1 FROM facdb_base AS b
                WHERE b.uid = c.uid
            ) THEN 'record not found'
            WHEN n.uid IS NOT null THEN 'not applied'
            ELSE 'applied'
        END AS status
    FROM manual_corrections AS c
    LEFT JOIN corrections_not_applied AS n ON c.uid = n.uid AND c.field = n.field
),

review AS (
    SELECT
        coalesce(c.uid, a.uid) AS uid,
        coalesce(c.status, 'new') AS status,
        coalesce(c.field, a.field) AS field,
        CASE WHEN c.uid IS null THEN a.old_value ELSE c.old_value END AS old_value,
        c.new_value,
        c.note,
        c.current_value,
        a.issues,
        a.address_bin,
        a.address_bbl,
        a.pluto_address,
        a.pluto_owner
    FROM corrections AS c
    FULL JOIN agency_bin_bbl_conflicts AS a ON c.uid = a.uid AND c.field = a.field
)

SELECT
    review.uid,
    base.source AS datasource,
    coalesce(facdb.facname, base.facname) AS facname,
    coalesce(facdb.address, base.address) AS address,
    review.status,
    review.field,
    review.old_value,
    review.current_value,
    review.new_value,
    review.note,
    review.issues,
    coalesce(facdb.bin::text, base.bin::text) AS bin,
    coalesce(facdb.bbl::text, base.bbl::text) AS bbl,
    review.address_bin,
    review.address_bbl,
    review.pluto_address,
    review.pluto_owner
INTO review_corrections
FROM review
LEFT JOIN facdb_base AS base ON review.uid = base.uid
LEFT JOIN facdb ON review.uid = facdb.uid
-- Confidential sites stay out of every export
WHERE
    review.uid NOT IN (
        SELECT uid FROM hra_facilities
        WHERE confidential::boolean
    )
ORDER BY datasource, facname, review.uid, review.field;

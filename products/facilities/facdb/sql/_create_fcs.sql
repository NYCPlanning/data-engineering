-- Facility condition scores (FCS) from AIMS, one set per surveyed building.
--
-- AIMS records carry their own asset's scores. Where a BIN has one AIMS asset,
-- the other sources' facility records there take its scores, and the AIMS record
-- is dropped as a repeat of them. Where a BIN has several AIMS assets, each keeps
-- its own record, and the other records there stay unscored, since no one asset
-- describes the building. Program records never get scores.

ALTER TABLE facdb ADD COLUMN IF NOT EXISTS asset_id integer;
ALTER TABLE facdb ADD COLUMN IF NOT EXISTS fcs_score_total smallint;
ALTER TABLE facdb ADD COLUMN IF NOT EXISTS fcs_letter_grade_total text;
ALTER TABLE facdb ADD COLUMN IF NOT EXISTS fcs_score_architectural smallint;
ALTER TABLE facdb ADD COLUMN IF NOT EXISTS fcs_letter_grade_architectural text;
ALTER TABLE facdb ADD COLUMN IF NOT EXISTS fcs_score_systems smallint;
ALTER TABLE facdb ADD COLUMN IF NOT EXISTS fcs_letter_grade_systems text;
ALTER TABLE facdb ADD COLUMN IF NOT EXISTS fcs_assessment_year smallint;
ALTER TABLE facdb ADD COLUMN IF NOT EXISTS fcs_assessment_month smallint;
ALTER TABLE facdb ADD COLUMN IF NOT EXISTS fcs_assessment_date date;

-- The public grades show AIMS's F as D
UPDATE facdb SET
    asset_id = a.asset_number::integer,
    fcs_score_total = round(a.condition_score::numeric),
    fcs_letter_grade_total = a.condition_grade_public,
    fcs_score_architectural = round(a.architecture_condition_score::numeric),
    fcs_letter_grade_architectural = a.architecture_condition_grade_public,
    fcs_score_systems = round(a.systems_condition_score::numeric),
    fcs_letter_grade_systems = a.systems_condition_grade_public,
    fcs_assessment_year = a.survey_year::smallint,
    -- survey_id is aims-<asset number>-<yyyymmdd of the survey>
    fcs_assessment_month = extract(MONTH FROM to_date(right(a.survey_id, 8), 'YYYYMMDD')),
    fcs_assessment_date = to_date(right(a.survey_id, 8), 'YYYYMMDD')
FROM omb_aims_buildings AS a
WHERE facdb.uid = a.uid;

CREATE TEMP TABLE single_asset_bins AS
SELECT
    bin,
    min(uid) AS uid
FROM facdb
WHERE datasource = 'omb_aims_buildings' AND bin IS NOT NULL
GROUP BY bin
HAVING count(*) = 1;

UPDATE facdb SET
    asset_id = aims.asset_id,
    fcs_score_total = aims.fcs_score_total,
    fcs_letter_grade_total = aims.fcs_letter_grade_total,
    fcs_score_architectural = aims.fcs_score_architectural,
    fcs_letter_grade_architectural = aims.fcs_letter_grade_architectural,
    fcs_score_systems = aims.fcs_score_systems,
    fcs_letter_grade_systems = aims.fcs_letter_grade_systems,
    fcs_assessment_year = aims.fcs_assessment_year,
    fcs_assessment_month = aims.fcs_assessment_month,
    fcs_assessment_date = aims.fcs_assessment_date
FROM single_asset_bins AS s
INNER JOIN facdb AS aims ON s.uid = aims.uid
WHERE
    facdb.bin = s.bin
    AND facdb.datasource <> 'omb_aims_buildings'
    AND facdb.rectype = 'facility';

DELETE FROM facdb
WHERE uid IN (
    SELECT s.uid
    FROM single_asset_bins AS s
    WHERE EXISTS (
        SELECT 1 FROM facdb AS other
        WHERE
            other.bin = s.bin
            AND other.datasource <> 'omb_aims_buildings'
            AND other.rectype = 'facility'
    )
);

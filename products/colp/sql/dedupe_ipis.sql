/*
DESCRIPTION:
    Removes duplicate rows from DCAS IPIS and gives each row a stable uid.
    The uid is a hash of the columns that identify a record:
    bbl, agency, primary_use_code and owned/leased.
    It leaves out ogc_fid and data_library_version, which change on every load.
    When several rows share a uid, the first one in the source file is kept.

INPUTS:
    dcas_ipis

OUTPUTS:
    dcas_ipis_deduped (
        * uid,
        all dcas_ipis columns except ogc_fid and data_library_version
    )
*/

DROP TABLE IF EXISTS dcas_ipis_deduped CASCADE;
SELECT DISTINCT ON (uid) *
INTO dcas_ipis_deduped
FROM (
    SELECT
        md5(concat_ws(
            '|',
            coalesce(bbl, ''),
            coalesce(agency, ''),
            coalesce(primary_use_code, ''),
            coalesce("owned/leased", ''),
            coalesce(u_a_use_code, ''),
            coalesce(u_f_use_code, '')
        )) AS uid,
        *
    FROM dcas_ipis
) AS a
ORDER BY uid, ogc_fid;

ALTER TABLE dcas_ipis_deduped
DROP COLUMN IF EXISTS ogc_fid,
DROP COLUMN IF EXISTS data_library_version;

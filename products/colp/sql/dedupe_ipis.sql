/*
DESCRIPTION:
    Removes duplicate rows from DCAS IPIS and gives each row a stable natural_key.
    The natural_key is a hash of the columns that identify a record:
    bbl, agency, primary_use_code and owned/leased.
    It leaves out ogc_fid and data_library_version, which change on every load.
    When several rows share a natural_key, the first one in the source file is kept.

INPUTS:
    dcas_ipis

OUTPUTS:
    dcas_ipis_deduped (
        * natural_key,
        all dcas_ipis columns except ogc_fid and data_library_version
    )
*/

DROP TABLE IF EXISTS dcas_ipis_deduped CASCADE;
SELECT DISTINCT ON (natural_key) *
INTO dcas_ipis_deduped
FROM (
    SELECT
        concat_ws(
            '|',
            coalesce(bbl, ''),
            coalesce(agency, ''),
            coalesce(primary_use_code, ''),
            coalesce("owned/leased", ''),
            coalesce(u_a_use_code, ''),
            coalesce(u_f_use_code, '')
        ) AS natural_key,
        *
    FROM dcas_ipis
) AS a
ORDER BY natural_key, ogc_fid;

ALTER TABLE dcas_ipis_deduped
DROP COLUMN IF EXISTS ogc_fid,
DROP COLUMN IF EXISTS data_library_version;

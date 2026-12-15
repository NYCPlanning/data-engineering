{{ config(tags=['after_geocode']) }}
-- Create QAQC table of records with modified house numbers
-- Was part of sql/colp_qaqc.sql.

SELECT
    a.uid,
    a.dcas_bbl,
    a.dcas_hnum,
    a.display_hnum,
    a.dcas_sname,
    a.sname_1b,
    b.parcel_name,
    b.agency,
    b.primary_use_code,
    b.primary_use_text
FROM {{ ref('ipis_colp_georesults') }} AS a
INNER JOIN {{ ref('stg__dcas_ipis') }} AS b
    ON a.natural_key = b.natural_key
WHERE
    a.dcas_hnum <> a.display_hnum
    OR (a.dcas_hnum IS NOT NULL AND a.display_hnum = '')
    OR (a.dcas_hnum IS NULL AND a.display_hnum <> '')

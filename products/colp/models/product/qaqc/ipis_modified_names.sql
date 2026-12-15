{{ config(tags=['after_geocode']) }}
-- Create QAQC table of records with modified parcel names
-- Was part of sql/colp_qaqc.sql.

WITH _ipis_modified_names AS (
    SELECT
        a.uid,
        a.dcas_bbl,
        a.dcas_hnum,
        a.display_hnum,
        a.dcas_sname,
        a.sname_1b,
        b.parcel_name,
        a."PARCELNAME" AS display_name,
        b.agency,
        b.primary_use_code,
        b.primary_use_text
    FROM {{ ref('ipis_colp_georesults') }} AS a
    INNER JOIN {{ ref('stg__dcas_ipis') }} AS b
        ON a.natural_key = b.natural_key
    WHERE b.parcel_name <> a."PARCELNAME"
),
distinct_rows AS (
    SELECT DISTINCT
        a.*,
        b.reviewed
    FROM _ipis_modified_names AS a
    LEFT JOIN {{ ref('reviewed_modified_names') }} AS b
        ON
            a.dcas_bbl = b.dcas_bbl
            AND a.parcel_name = b.parcel_name
            AND a.display_name = b.display_name
)
SELECT *
FROM distinct_rows
ORDER BY reviewed, dcas_bbl, parcel_name

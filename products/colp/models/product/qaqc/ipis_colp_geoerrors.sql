{{ config(tags=['after_geocode']) }}
-- Create QAQC table of addresses that return errors from 1B
-- Was part of sql/colp_qaqc.sql.

SELECT
    a.uid,
    a.dcas_bbl,
    b."MAPBBL" AS dcas_map_bbl,
    a.display_hnum,
    a.dcas_hnum,
    a.dcas_sname,
    a.hnum_1b,
    a.sname_1b,
    a.bbl_1b,
    a.grc_1e,
    a.rsn_1e,
    a.warn_1e,
    a.msg_1e,
    a.grc_1a,
    a.rsn_1a,
    a.warn_1a,
    a.msg_1a,
    a."AGENCY",
    a."PARCELNAME",
    a."USECODE",
    a."USETYPE",
    a."OWNERSHIP",
    a."CATEGORY",
    a."EXPANDCAT",
    a."EXCATDESC",
    a."LEASED",
    a."FINALCOM",
    a."AGREEMENT",
    (CASE
        WHEN
            left(a."USECODE", 2)
            IN ('01', '02', '03', '05', '06', '07', '12')
            THEN '1'
        ELSE '0'
    END) AS building
FROM {{ ref('ipis_colp_georesults') }} AS a
INNER JOIN {{ ref('int__colp_with_uid') }} AS b
    ON a.natural_key = b.natural_key
-- Exclude records where both GRC are 00
WHERE (a.grc_1e <> '00' OR a.grc_1a <> '00')
/*
Exclude records where either one or both are 01
having reasons other than 1 - 9, B, C, I, J
*/
AND NOT (
    (
        a.grc_1e = '00'
        AND (
            a.grc_1a = '01'
            AND a.rsn_1a IN ('1', '2', '3', '4', '5', '6', '7', '8', '9', 'B', 'C', 'I', 'J')
        )
    )
    OR
    (
        a.grc_1a = '00'
        AND (
            a.grc_1e = '01'
            AND a.rsn_1e IN ('1', '2', '3', '4', '5', '6', '7', '8', '9', 'B', 'C', 'I', 'J')
        )
    )
    OR
    (
        (
            a.grc_1a = '01'
            AND a.rsn_1a IN ('1', '2', '3', '4', '5', '6', '7', '8', '9', 'B', 'C', 'I', 'J')
        )
        AND
        (
            a.grc_1e = '01'
            AND a.rsn_1e IN ('1', '2', '3', '4', '5', '6', '7', '8', '9', 'B', 'C', 'I', 'J')
        )
    )
)

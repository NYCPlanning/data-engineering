{{ config(tags=['after_geocode']) }}
-- House numbers the build changed (#414): recovered from ALTERNATE ADDRESS
-- because Excel turned them into dates, or blanked because they aren't house
-- numbers. The rules are in int__colp_geocoded.

SELECT
    a.uid,
    a."BBL",
    b.house_number AS dcas_hnum,
    b.alternate_address AS dcas_alternate_address,
    b.street_name AS dcas_sname,
    a."HNUM",
    (CASE
        WHEN a."HNUM" IS NULL THEN 'blanked'
        ELSE 'recovered'
    END) AS action
FROM {{ ref('int__colp_with_uid') }} AS a
INNER JOIN {{ ref('stg__dcas_ipis') }} AS b
    ON a.natural_key = b.natural_key
WHERE
    nullif(trim(b.house_number), '') IS NOT NULL
    AND trim(b.house_number) <> '0'
    AND (
        (a."HNUM" IS NULL AND regexp_replace(b.house_number, '[^a-zA-Z0-9]', '', 'g') <> '')
        OR trim(b.house_number) ~* (
            '^([0-9]{1,2}-(jan|feb|mar|apr|may|jun|jul|aug|sep|oct|nov|dec)'
            || '|(jan|feb|mar|apr|may|jun|jul|aug|sep|oct|nov|dec)-[0-9]{2})$'
        )
    )

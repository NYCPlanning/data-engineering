{{ config(materialized='table') }}

-- the grantees on each lot's latest deeds. A lot can have several deeds on its latest date.
WITH latest AS (
    SELECT *
    FROM {{ ref('int_acris_deed_lots') }}
    QUALIFY deed_date = max(deed_date) OVER (PARTITION BY bbl)
)

SELECT DISTINCT
    latest.bbl,
    latest.document_id,
    latest.doc_type,
    latest.deed_date,
    grantee.name,
    {{ match_key('grantee.name') }} AS match_key,
    {{ bare_key('grantee.name') }} AS bare_key,
    {{ person_key('grantee.name') }} AS person_key,
    concat_ws(', ', grantee.address_1, grantee.address_2, grantee.city, grantee.state, grantee.zip) AS address,
    {{ address_key('grantee.address_1', 'grantee.zip') }} AS address_key
FROM latest
INNER JOIN {{ ref('stg_acris_second_parties') }} AS grantee USING (document_id)

-- one row per deed and lot. DISTINCT also collapses Master's duplicate rows, which differ only in
-- good_through_date.
SELECT DISTINCT
    master.document_id,
    master.doc_type,
    legals.bbl,
    coalesce(master.document_date, master.recorded_datetime)::DATE AS deed_date
FROM {{ ref('stg_acris_master') }} AS master
INNER JOIN {{ ref('stg_acris_legals') }} AS legals USING (document_id)
WHERE
    master.doc_type IN ('{{ var("acris_deed_types") | join("', '") }}')
    -- Master's recorded_borough is 1 for most recent documents wherever the lot is, so Legals sets the borough
    AND legals.borough IN ('{{ var("acris_boroughs").values() | join("', '") }}')

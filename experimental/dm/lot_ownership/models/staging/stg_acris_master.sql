SELECT
    document_id,
    doc_type,
    document_date,
    recorded_datetime,
    good_through_date
FROM {{ source('recipes', 'dof_acris_master') }}

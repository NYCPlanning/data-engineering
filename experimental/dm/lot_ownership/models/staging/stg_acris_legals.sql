SELECT
    document_id,
    borough,
    {{ bbl('borough', 'block', 'lot') }} AS bbl
FROM {{ source('recipes', 'dof_acris_legals') }}

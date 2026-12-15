SELECT
    document_id,
    name,
    address_1,
    address_2,
    city,
    state,
    zip
FROM {{ source('recipes', 'dof_acris_second_parties') }}

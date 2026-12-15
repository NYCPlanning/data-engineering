SELECT bbl
FROM {{ ref('dim_lot') }}
WHERE has_public_ownership::INT + is_owned_by_an_entity::INT + is_owned_by_a_trust::INT
    + is_owned_by_an_individual::INT + has_no_owner_name::INT != 1

-- IPIS with tidy column names and formats. No business logic.

WITH source AS (
    SELECT * FROM {{ source('recipe_sources', 'dcas_ipis') }}
)

SELECT
    bbl,
    boro,
    block,
    lot,
    cd,
    house_number,
    street_name,
    parcel_name,
    agency,
    owner,
    "owned/leased" AS owned_leased,
    use_status,
    x_coord,
    y_coord,
    -- Older library-era files stored codes as floats ("1910.0"). Keep only the 4-digit code.
    lpad(split_part(primary_use_code, '.', 1), 4, '0') AS primary_use_code,
    primary_use_text,
    nullif(trim(split_part(u_a_use_code, '.', 1)), '') AS u_a_use_code,
    u_a_use_text,
    nullif(trim(split_part(u_f_use_code, '.', 1)), '') AS u_f_use_code,
    u_f_use_text
FROM source

SELECT
    lot.bbl,
    lot.bbl IN (SELECT bbl FROM {{ ref('stg_hpd_registrations') }}) AS has_hpd_registration
FROM {{ ref('int_lot_spine') }} AS lot

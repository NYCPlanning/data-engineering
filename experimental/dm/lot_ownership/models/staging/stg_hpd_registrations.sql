SELECT
    registrationid AS registration_id,
    {{ bbl('boroid', 'block', 'lot') }} AS bbl,
    bin,
    strptime(lastregistrationdate, '%m/%d/%Y')::DATE AS last_registration_date
FROM {{ source('recipes', 'hpd_registrations') }}

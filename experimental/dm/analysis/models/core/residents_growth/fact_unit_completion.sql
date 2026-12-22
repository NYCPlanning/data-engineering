SELECT
    job_number,
    job_type,
    bbl,
    bin,
    borocd,
    nta2020,
    boroct2020,
    date_complete,
    complete_year,
    classa_net,
    is_inactive
FROM {{ ref('int_unit_completion_spine') }}

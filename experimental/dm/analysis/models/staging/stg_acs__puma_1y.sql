-- NYC's 2020 PUMAs (state 36, PUMA codes 04xxx), one row per ACS 1-year release, PUMA, and variable, e.g.
-- B25070_010. Negative codes become nulls.
WITH pumas AS (
    SELECT
        regexp_extract(filename, 'acsdt1y([0-9]{4})-', 1)::integer AS acs_year,
        substr(GEO_ID, 12, 5) AS puma,
        * EXCLUDE (filename)
    FROM {{ source('sources', 'acs_1y') }}
    WHERE GEO_ID LIKE '795P200US3604%'
),

estimates AS (
    UNPIVOT pumas ON COLUMNS('_E[0-9]+$') INTO NAME variable VALUE estimate
),

margins AS (
    UNPIVOT pumas ON COLUMNS('_M[0-9]+$') INTO NAME variable VALUE moe
)

SELECT
    estimates.acs_year,
    estimates.puma,
    replace(estimates.variable, '_E', '_') AS variable,
    nullif(greatest(estimates.estimate::double, -1), -1) AS estimate,
    nullif(greatest(margins.moe::double, -1), -1) AS moe
FROM estimates
LEFT JOIN margins
    ON
        estimates.acs_year = margins.acs_year
        AND estimates.puma = margins.puma
        AND replace(estimates.variable, '_E', '_') = replace(margins.variable, '_M', '_')

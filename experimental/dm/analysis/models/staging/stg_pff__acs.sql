-- Only the census tract, NTA, CDTA, borough, and citywide rows. The borough and citywide rows with every variable are
-- labeled Boro2010 and City2010, even in this file's 2020-2024 estimates; City2020 has only a subset.
SELECT
    CASE labs_geotype WHEN 'CT2020' THEN 'census_tract' WHEN 'NTA2020' THEN 'nta' WHEN 'CDTA2020' THEN 'cdta' WHEN 'Boro2010' THEN 'borough' WHEN 'City2010' THEN 'city' END AS geography,
    labs_geoid AS geoid,
    pff_variable,
    e AS estimate,
    m AS margin_of_error,
    c AS coefficient_of_variation
FROM {{ source('sources', 'pff_acs_2024') }}
WHERE labs_geotype IN ('CT2020', 'NTA2020', 'CDTA2020', 'Boro2010', 'City2010')

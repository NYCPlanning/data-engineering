-- ACS controls these to agree, so a mismatch means a variable is mapped to the wrong column
SELECT *
FROM {{ ref('fact_puma_acs_1y') }}
WHERE
    owner_households + renter_households <> households
    OR housing_units - vacant_units <> households

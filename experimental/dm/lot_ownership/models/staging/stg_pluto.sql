SELECT
    bbl::BIGINT::VARCHAR AS bbl,
    borough,
    block::INT AS block,
    lot::INT AS lot,
    address,
    zipcode,
    cd,
    bldgclass,
    landuse,
    unitsres::INT AS unitsres,
    ownertype,
    ownername,
    condono
FROM {{ source('recipes', 'dcp_pluto') }}

{{ config(tags=['after_geocode']) }}
-- QAQC table of records placed by the fallback (address or DCAS x/y) instead of
-- their IPIS BBL. Exported as csv so reviewers can check them.

SELECT * FROM {{ ref('int__geo_fallback') }}

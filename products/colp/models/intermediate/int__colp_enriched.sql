{{ config(tags=['after_geocode']) }}
-- Adds the street name from Geosupport 1B, the community district from PLUTO and the
-- cleaned-up parcel name. Was the sname_merge, pluto_merge and normed_name_merge steps.

WITH sname_merge AS (
    SELECT
        a.*,
        b.sname_1b AS sname
    FROM {{ ref('int__colp_geocoded') }} AS a
    LEFT JOIN {{ source('recipe_sources', 'geo_qaqc') }} AS b
        ON a.natural_key = b.natural_key
),

pluto_merge AS (
    SELECT
        a.*,
        -- Get CD from pluto, using donating BBL for join
        cast(b.cd AS text) AS cd
    FROM sname_merge AS a
    LEFT JOIN {{ source('recipe_sources', 'dcp_pluto') }} AS b
        ON cast(cast(a.mapbbl AS numeric(19, 8)) AS text) = cast(b.bbl AS text)
)

SELECT
    a.*,
    b.new_name AS parcelname
FROM pluto_merge AS a
LEFT JOIN {{ ref('int__parcel_names') }} AS b
    ON a._parcelname = b.old_name

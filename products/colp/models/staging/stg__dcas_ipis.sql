-- DCAS IPIS, one row per natural_key, without the two loader columns.
-- Replaces sql/dedupe_ipis.sql (#3048). When several rows share a natural_key,
-- the first one in the source file (lowest ogc_fid) is kept.

WITH source AS (
    SELECT * FROM {{ source('recipe_sources', 'dcas_ipis') }}
),

keyed AS (
    SELECT
        concat_ws(
            '|',
            coalesce(bbl, ''),
            coalesce(agency, ''),
            coalesce(primary_use_code, ''),
            coalesce("owned/leased", ''),
            coalesce(u_a_use_code, ''),
            coalesce(u_f_use_code, '')
        ) AS natural_key,
        *
    FROM source
)

SELECT DISTINCT ON (natural_key)
    natural_key,
    {{ dbt_utils.star(from=source('recipe_sources', 'dcas_ipis'), except=['ogc_fid', 'data_library_version']) }}
FROM keyed
ORDER BY natural_key, ogc_fid

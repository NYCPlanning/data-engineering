-- CSCL-LOG-OURS-28, every build: how many G/N/X CommonPlaces with a B7SC have SECURITY_LEVEL 3
-- (public safety agency), which prod leaves out of the SAF but writes as LION gdb SAF
-- replicants and counts in SegCount (CSCL-LION-21, var fix_security_level_3_commonplaces),
-- their placeids, and whether the fix is on in this build. One row, also when the count is 0.
WITH changed AS (
    SELECT
        placeid::VARCHAR AS placeid,
        saftype
    FROM {{ source('recipe_sources', 'dcp_cscl_commonplace_gdb') }}
    WHERE
        saftype IN ('G', 'N', 'X')
        AND b7sc IS NOT NULL
        AND security_level::INT = 3
)
SELECT
    'warning' AS log_level,
    'security level 3 commonplace' AS error_category,
    'CSCL-LOG-OURS-28' AS log_message_id,
    NULL::VARCHAR AS globalid,
    'commonplace' AS source_feature_layer,
    NULL::VARCHAR AS record_id_type,
    NULL::VARCHAR AS record_id,
    {% if var('fix_security_level_3_commonplaces') -%}
    {{ log_message(
        "{} G/N/X CommonPlaces ({}) have SECURITY_LEVEL 3. The security level 3 fix is ON in this build "
        "(fix_security_level_3_commonplaces = true): they are left out of SAF and the LION gdb, where prod "
        "leaves them out of SAF only and writes their LION gdb SAF replicants (CSCL-LION-21)",
        ["count(*)", "coalesce(string_agg(placeid || ' ' || saftype, ', ' ORDER BY placeid), 'none')"]
    ) }}
    {%- else -%}
    {{ log_message(
        "{} G/N/X CommonPlaces ({}) have SECURITY_LEVEL 3. The security level 3 fix is OFF in this build "
        "(fix_security_level_3_commonplaces = false): they are left out of SAF but written as LION gdb SAF "
        "replicants and counted in SegCount, as prod writes them (CSCL-LION-21)",
        ["count(*)", "coalesce(string_agg(placeid || ' ' || saftype, ', ' ORDER BY placeid), 'none')"]
    ) }}
    {%- endif %} AS message,
    count(*) AS record_count,
    NULL::VARCHAR AS output_filename
FROM changed

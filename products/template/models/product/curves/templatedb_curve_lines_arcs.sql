{{ config(materialized='table') }}

-- The arcs of templatedb_curve_lines (exports.tables finds them by the _arcs suffix)
SELECT * FROM {{ source('tdb_sources', 'template_curve_lines_arcs') }}

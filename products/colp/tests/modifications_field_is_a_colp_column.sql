-- depends_on: {{ ref('int__colp') }}
{{ config(tags=['after_geocode']) }}
-- noqa: disable=all
-- Fails (returns rows) for a fix in seeds/modifications.csv that names a column int__colp_corrected
-- can't change: a typo, a column COLP doesn't have, or DCPEDITED/GEOM. The old apply_correction
-- procedure stopped the build on these too.
{%- set names = colp_correctable_columns() | map(attribute='name') | list %}

SELECT m.*
FROM {{ ref('modifications') }} AS m
{%- if names %}
WHERE m.field NOT IN ({% for n in names %}'{{ n }}'{{ ", " if not loop.last }}{% endfor %})
{%- endif %}

{% macro colp_correctable_columns() %}
    {#-
    The int__colp columns a fix in seeds/modifications.csv can change: every COLP column
    (the upper-case ones) except DCPEDITED, which the fixes set, and GEOM. Read from the
    built int__colp table when the SQL is compiled, so a fix can name any column, as with
    the old apply_correction procedure, and a new column needs no change here.
    -#}
    {%- set columns = [] -%}
    {%- if execute -%}
        {%- for col in adapter.get_columns_in_relation(ref('int__colp')) -%}
            {%- if col.name == col.name.upper() and col.name not in ['DCPEDITED', 'GEOM'] -%}
                {%- do columns.append(col) -%}
            {%- endif -%}
        {%- endfor -%}
    {%- endif -%}
    {{ return(columns) }}
{% endmacro %}

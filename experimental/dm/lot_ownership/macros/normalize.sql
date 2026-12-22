{#-
Names and addresses are normalized the same way everywhere: uppercase, punctuation dropped, whitespace
collapsed, and common suffixes spelled one way. Nothing fuzzier than that.
-#}

{% macro norm_name(s) -%}
nullif(trim(regexp_replace(regexp_replace(regexp_replace(
    upper({{ s }}),
    '[.,''"`]', '', 'g'),
    '[^A-Z0-9& ]', ' ', 'g'),
    '\s+', ' ', 'g')), '')
{%- endmacro %}

{% macro norm_entity(s) -%}
regexp_replace(regexp_replace(regexp_replace(regexp_replace(
    {{ norm_name(s) }},
    ' LIMITED LIABILITY COMPANY$| L L C$', ' LLC'),
    ' INCORPORATED$', ' INC'),
    ' CORPORATION$', ' CORP'),
    ' LIMITED PARTNERSHIP$| L P$', ' LP')
{%- endmacro %}

{#- the entity suffixes norm_entity spells one way, and a few it leaves alone #}
{% macro entity_suffix_pattern() -%}
' (LLC|INC|CORP|CO|LP|LTD|LLP)$'
{%- endmacro %}

{#- PTS splits some long names with a stray space ("CORPORATI ON"), so names are matched with spaces removed #}
{% macro match_key(s) -%}
replace({{ norm_entity(s) }}, ' ', '')
{%- endmacro %}

{#- the same without an entity suffix, so "245 PD REALTY" and "245 PD REALTY LLC" match #}
{% macro bare_key(s) -%}
replace(regexp_replace({{ norm_entity(s) }}, {{ entity_suffix_pattern() }}, ''), ' ', '')
{%- endmacro %}

{#- the words in a name that say who it is, without ones many unrelated owners share #}
{% macro name_words(s) -%}
list_filter(string_split({{ norm_name(s) }}, ' '), lambda w:
    length(w) > 2 AND NOT regexp_matches(w, '^[0-9]+$') AND w NOT IN (
    'LLC', 'INC', 'CORP', 'LTD', 'LLP', 'THE', 'AND', 'REALTY', 'ASSOCIATES', 'ASSOC', 'HOLDINGS', 'PROPERTIES',
    'PROPERTY', 'MANAGEMENT', 'DEVELOPMENT', 'HOUSING', 'FUND', 'GROUP', 'PARTNERS', 'NEW', 'YORK', 'BRONX',
    'TRUST', 'TRUSTEE', 'ESTATE', 'OWNER', 'OWNERS', 'AVE', 'AVENUE', 'STREET', 'EAST', 'WEST', 'NORTH', 'SOUTH',
    'COMPANY', 'CORPORATION', 'HDFC', 'APARTMENTS'))
{%- endmacro %}

{#-
PTS and ACRIS write people "LAST, FIRST". Flipping that lines it up with "FIRST LAST". Titles and generational
suffixes are dropped, so "MR. & MRS. JAMES MARTIN" and "MARTIN, JAMES JR" both become "JAMES MARTIN".
-#}
{% macro person_key(s) -%}
nullif(trim(regexp_replace(regexp_replace(regexp_replace(
    CASE WHEN {{ s }} LIKE '%,%'
        THEN {{ norm_name("split_part(" ~ s ~ ", ',', 2) || ' ' || split_part(" ~ s ~ ", ',', 1)") }}
        ELSE {{ norm_name(s) }} END,
    '\b(MR|MRS|MS|DR|JR|SR|II|III|IV)\b', '', 'g'),
    '\s+', ' ', 'g'),
    '^[ &]+|[ &]+$', '', 'g')), '')
{%- endmacro %}

{#-
House number and street only, so apartments and suites at one building compare equal.
"21st street 2nd floor" and "21 STREET" both become "21 ST".
-#}
{% macro norm_address(s) -%}
regexp_replace(regexp_replace(regexp_replace(regexp_replace(
    regexp_replace(regexp_replace(regexp_replace({{ norm_name(s) }},
    '(\s\d+(ST|ND|RD|TH))?\s+(SUITE|STE|FL|FLR|FLOOR|APT|UNIT|RM|ROOM)\b.*$', ''),
    '\b(\d+)(ST|ND|RD|TH)\b', '\1', 'g'),
    '\bAVENUE\b', 'AVE', 'g'),
    '\bSTREET\b', 'ST', 'g'),
    '\bROAD\b', 'RD', 'g'),
    '\bPLACE\b', 'PL', 'g'),
    '\bBOULEVARD\b', 'BLVD', 'g')
{%- endmacro %}

{#- the house number and street, and the borough from the ZIP code, or the ZIP's first three digits outside the
    city. One street address can be in several boroughs, and the rest of a ZIP is often mistyped or out of date.
    Null without a ZIP. #}
{% macro address_key(s, zip) -%}
CASE WHEN regexp_matches(trim({{ zip }}), '^\d{5}') AND NOT starts_with(trim({{ zip }}), '00000')
    THEN nullif(trim({{ norm_address(s) }}), '') || ' ' || CASE
        WHEN left(trim({{ zip }}), 3) IN ('100', '101', '102') THEN 'MN'
        WHEN left(trim({{ zip }}), 3) = '103' THEN 'SI'
        WHEN left(trim({{ zip }}), 3) = '104' THEN 'BX'
        WHEN left(trim({{ zip }}), 3) = '112' THEN 'BK'
        WHEN left(trim({{ zip }}), 3) IN ('110', '111', '113', '114', '116') THEN 'QN'
        ELSE left(trim({{ zip }}), 3)
    END
END
{%- endmacro %}

{#- a BBL from its parts, as text #}
{% macro bbl(borough, block, lot) -%}
concat({{ borough }}, lpad({{ block }}, 5, '0'), lpad({{ lot }}, 4, '0'))
{%- endmacro %}

{{ config(materialized='table') }}

SELECT
    dos_id,
    entity_name,
    {{ norm_entity('entity_name') }} AS entity_key,
    {{ match_key('entity_name') }} AS entity_match_key,
    {{ bare_key('entity_name') }} AS entity_bare_key,
    entity_type,
    filing_date,
    process_name,
    concat_ws(' ', process_address_1, process_address_2, process_city, process_zip) AS process_address,
    {{ address_key('process_address_1', 'process_zip') }} AS process_address_key,
    ceo_name,
    registered_agent_name
FROM {{ ref('stg_nys_entities') }}

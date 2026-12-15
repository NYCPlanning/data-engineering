SELECT
    dos_id,
    current_entity_name AS entity_name,
    entity_type,
    initial_dos_filing_date AS filing_date,
    dos_process_name AS process_name,
    dos_process_address_1 AS process_address_1,
    dos_process_address_2 AS process_address_2,
    dos_process_city AS process_city,
    dos_process_zip AS process_zip,
    ceo_name,
    registered_agent_name
FROM {{ source('recipes', 'nysdos_active_corporations') }}

-- how many NYS entities share each process address. Registered agent services have tens of thousands.
SELECT
    process_address_key,
    count(*) AS nys_entities
FROM {{ ref('int_nys_entities') }}
WHERE process_address_key IS NOT NULL
GROUP BY process_address_key

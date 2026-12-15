SELECT
    address_lot.process_address_key,
    count(DISTINCT lot.owner_match_key) AS owner_names,
    any_value(nys_address.nys_entities) AS nys_entities
FROM {{ ref('int_process_address_lots') }} AS address_lot
INNER JOIN {{ ref('int_lot_owners') }} AS lot USING (bbl)
INNER JOIN {{ ref('int_nys_process_addresses') }} AS nys_address USING (process_address_key)
GROUP BY address_lot.process_address_key

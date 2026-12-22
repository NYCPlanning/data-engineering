SELECT
    pair.bbl_a,
    pair.bbl_b,
    lot_a.borough AS borough_a,
    lot_b.borough AS borough_b,
    lot_a.ownername AS owner_name_a,
    lot_b.ownername AS owner_name_b,
    lot_a.address AS address_a,
    lot_b.address AS address_b,
    pair.is_same_block,
    pair.shares_dos_id,
    pair.shares_entity_name,
    pair.shares_person_name,
    pair.shares_grantee_address,
    pair.shares_process_address,
    pair.shared_dos_id,
    pair.shared_grantee_address,
    pair.shared_process_address,
    line.geom
FROM {{ ref('int_lot_pairs') }} AS pair
INNER JOIN {{ ref('int_lot_owners') }} AS lot_a ON pair.bbl_a = lot_a.bbl
INNER JOIN {{ ref('int_lot_owners') }} AS lot_b ON pair.bbl_b = lot_b.bbl
LEFT JOIN {{ ref('int_lot_pair_lines') }} AS line ON pair.bbl_a = line.bbl_a AND pair.bbl_b = line.bbl_b

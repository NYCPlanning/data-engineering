SELECT
    owner.bbl,
    owner.borough_block,
    owner.borough,
    owner.block,
    owner.lot,
    owner.address,
    owner.ownername AS owner_name,
    owner.ownertype AS owner_type,
    owner.has_public_ownership,
    owner.is_owned_by_an_entity,
    owner.is_owned_by_a_trust,
    owner.is_owned_by_an_individual,
    owner.has_no_owner_name,
    owner.is_fully_tax_exempt,
    owner.is_condo_billing_lot,
    owner.has_one_nys_entity,
    owner.has_several_nys_entities,
    owner.nys_match_method,
    owner.nys_entity_name,
    owner.dos_id,
    owner.process_address_nys_entities,
    hpd.has_hpd_registration,
    deed.has_acris_coverage,
    deed.latest_deed_date,
    deed.latest_deed_grantees,
    deed.is_pts_owner_a_latest_grantee,
    link.linked_lots,
    link.linked_lots_on_block,
    link.is_linked_by_owner_name,
    link.is_linked_by_owner_name_on_block,
    link.is_linked_by_address,
    link.is_linked_by_address_on_block,
    link.lot_group,
    link_group.link_group_id,
    link_group.link_group_name,
    link_group.link_group_lots,
    mappluto.geom
FROM {{ ref('int_lot_owners') }} AS owner
INNER JOIN {{ ref('int_lot_hpd_features') }} AS hpd USING (bbl)
INNER JOIN {{ ref('int_lot_deed_features') }} AS deed USING (bbl)
INNER JOIN {{ ref('int_lot_link_features') }} AS link USING (bbl)
INNER JOIN {{ ref('int_lot_link_groups') }} AS link_group USING (bbl)
LEFT JOIN {{ ref('stg_mappluto') }} AS mappluto USING (bbl)

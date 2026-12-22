{{ config(materialized='table') }}

-- one row per pair of lots that share at least one counted link, with what they share
SELECT
    a.bbl AS bbl_a,
    b.bbl AS bbl_b,
    a.borough_block = b.borough_block AS is_same_block,
    bool_or(a.link_type = 'dos_id') AS shares_dos_id,
    bool_or(a.link_type = 'pts_entity_name') AS shares_entity_name,
    bool_or(a.link_type = 'pts_person_name') AS shares_person_name,
    bool_or(a.link_type = 'latest_deed_grantee_address') AS shares_grantee_address,
    bool_or(a.link_type = 'nys_process_address') AS shares_process_address,
    min(a.link_key) FILTER (WHERE a.link_type = 'dos_id') AS shared_dos_id,
    min(a.link_key) FILTER (WHERE a.link_type = 'latest_deed_grantee_address') AS shared_grantee_address,
    min(a.link_key) FILTER (WHERE a.link_type = 'nys_process_address') AS shared_process_address
FROM {{ ref('int_lot_links') }} AS a
INNER JOIN {{ ref('int_lot_links') }} AS b USING (link_type, link_key)
WHERE a.bbl < b.bbl AND a.is_counted AND b.is_counted
GROUP BY a.bbl, b.bbl, a.borough_block = b.borough_block

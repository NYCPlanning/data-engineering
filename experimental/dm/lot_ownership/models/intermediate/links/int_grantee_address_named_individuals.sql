-- lots owned by an individual whose grantee address link counts: another owner at the address shares a name
-- word. Otherwise it's usually a buyer who lived at that address, often in an apartment building.
WITH address_lot AS (
    SELECT DISTINCT
        grantee.address_key,
        lot.bbl,
        lot.ownername,
        lot.is_owned_by_an_individual
    FROM {{ ref('int_acris_latest_deed_grantees') }} AS grantee
    INNER JOIN {{ ref('int_lot_owners') }} AS lot USING (bbl)
    WHERE grantee.address_key IS NOT NULL
)

SELECT DISTINCT
    a.address_key,
    a.bbl
FROM address_lot AS a
INNER JOIN address_lot AS b ON a.address_key = b.address_key AND a.bbl != b.bbl
WHERE a.is_owned_by_an_individual AND list_has_any({{ name_words('a.ownername') }}, {{ name_words('b.ownername') }})

-- owners whose lots the link groups split
SELECT known.owner_group, count(DISTINCT lot.link_group_id) AS link_groups
FROM {{ ref('white_plains_road_owner_groups') }} AS known
INNER JOIN {{ ref('dim_lot') }} AS lot USING (bbl)
WHERE known.owner_group IS NOT NULL
GROUP BY known.owner_group
HAVING count(DISTINCT lot.link_group_id) > 1

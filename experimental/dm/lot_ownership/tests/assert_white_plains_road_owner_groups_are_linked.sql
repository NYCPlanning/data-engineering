-- lots known to have one owner that the links miss
SELECT * FROM ({{ owner_group_pairs() }})
WHERE is_same_owner_group AND NOT is_linked

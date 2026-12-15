{{ config(severity='warn') }}

-- lots in one site with different owners that are linked anyway. Their owners were judged from PTS names
-- only, so a link here is worth a look, not necessarily wrong.
SELECT * FROM ({{ owner_group_pairs() }})
WHERE NOT is_same_owner_group AND is_linked

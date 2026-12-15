SELECT bbl_a, bbl_b, count(*) AS rows
FROM {{ ref('dim_lot_pair') }}
GROUP BY bbl_a, bbl_b
HAVING count(*) > 1 OR bbl_a >= bbl_b

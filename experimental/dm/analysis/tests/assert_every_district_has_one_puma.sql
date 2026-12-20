-- Every community district but the joint interest areas should be named in exactly one PUMA
SELECT
    spine.borocd,
    count(puma.puma) AS pumas
FROM {{ ref('int_cd_spine') }} AS spine
LEFT JOIN {{ ref('int_cd_puma_features') }} AS puma ON spine.borocd = puma.borocd
WHERE NOT spine.is_joint_interest_area
GROUP BY spine.borocd
HAVING count(puma.puma) <> 1

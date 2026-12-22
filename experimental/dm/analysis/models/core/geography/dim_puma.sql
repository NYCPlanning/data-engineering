SELECT
    spine.puma,
    spine.puma_name,
    spine.boro_code,
    spine.community_district_numbers
FROM {{ ref('int_puma_spine') }} AS spine
ORDER BY spine.puma

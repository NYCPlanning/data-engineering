-- Decides which agreement and disposition code each IPIS record has.
--
-- U-A-USE-CODE should hold agreements (1910, 1920, 1930) and U-F-USE-CODE dispositions (1600, 1610).
-- That's how every IPIS file through 2025 was laid out. DCAS swapped them in 20260128, and
-- 20260421 is mixed (#3053). By default we trust the documented layout, and the tests on
-- stg__dcas_ipis stop the build if a file breaks it. If DCAS can't fix the source, set the var
-- ipis_repair_use_codes to true and codes are moved by value instead, with the row flagged.

{% set agreements = "('1910', '1920', '1930')" %}
{% set dispositions = "('1600', '1610')" %}

SELECT
    *,
{% if var('ipis_repair_use_codes') %}
    CASE
        WHEN u_a_use_code IN {{ agreements }} THEN u_a_use_code
        WHEN u_f_use_code IN {{ agreements }} THEN u_f_use_code
    END AS agreement_code,
    CASE
        WHEN u_f_use_code IN {{ dispositions }} THEN u_f_use_code
        WHEN u_a_use_code IN {{ dispositions }} THEN u_a_use_code
    END AS disposition_code,
    coalesce(
        u_a_use_code IN {{ dispositions }} OR u_f_use_code IN {{ agreements }},
        false
    ) AS use_code_repaired
{% else %}
    u_a_use_code AS agreement_code,
    u_f_use_code AS disposition_code,
    false AS use_code_repaired
{% endif %}
FROM {{ ref('stg__dcas_ipis') }}

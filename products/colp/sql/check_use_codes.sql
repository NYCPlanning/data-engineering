-- Fail the build if IPIS has a u_a/u_f use code that COLP doesn't know how to map,
-- so a future change in the DCAS file gets noticed instead of silently mislabeling rows.
DO $$
DECLARE
    unknown_codes text;
BEGIN
    SELECT string_agg(DISTINCT code, ', ')
    INTO unknown_codes
    FROM (
        SELECT split_part(cast(u_a_use_code AS text), '.', 1) AS code FROM dcas_ipis
        UNION ALL
        SELECT split_part(cast(u_f_use_code AS text), '.', 1) FROM dcas_ipis
    ) AS codes
    WHERE coalesce(code, '') <> ''
        AND code NOT IN ('1600', '1610', '1900', '1910', '1920', '1930');

    IF unknown_codes IS NOT NULL THEN
        RAISE EXCEPTION 'Unexpected u_a/u_f use codes in dcas_ipis: %', unknown_codes;
    END IF;
END $$;

{{ config(tags=['after_geocode']) }}
-- IPIS records joined to their geocoding results (Geosupport BL on the input BBL),
-- with house number, agency, use code, agreement and final commitment cleaned up.
-- Drops owner R (NYCHA) records. Was the bbl_merge and geo_merge steps of create_colp.sql.

WITH bbl_merge AS (
    SELECT
        b.geo_bbl,
        a.*
    FROM {{ ref('stg__dcas_ipis') }} AS a
    LEFT JOIN {{ ref('int__geo_inputs') }} AS b
        ON a.natural_key = b.natural_key
)

SELECT
    natural_key,
    a.boro AS borough,
    a.block,
    a.lot,
    a.bbl,
    a.geo_bbl,
    -- Add geosupport-returned billing BBL
    (CASE
        WHEN b.bill_bbl = '0000000000' OR b.bill_bbl IS NULL
            THEN b.geo_bbl
        ELSE b.bill_bbl
    END) AS mapbbl,
    -- Cleaned house number. Anything that doesn't start with a digit
    -- (e.g. PIER, O, #NAME?) isn't a house number, so leave it blank (#414)
    (CASE
        WHEN hnum_clean.hnum ~ '^[0-9]' THEN hnum_clean.hnum
    END) AS hnum,
    -- Temporarily include source data sname
    a.street_name AS _sname,
    a.parcel_name AS _parcelname,
    (CASE
        WHEN a.agency = 'SFHZ' THEN 'PRIV'
        ELSE a.agency
    END) AS agency,
    -- Create temp use code field, without 1900 cleaning
    (lpad(split_part(cast(a.primary_use_code AS text), '.', 1), 4, '0')) AS _usecode,
    -- Create temp use type field, without 1900 cleaning
    replace(a.primary_use_text, 'STRUCTURESE', 'STRUCTURE') AS _usetype,
    -- Fill null ownership values
    (coalesce(a.owner, 'P')) AS ownership,
    nullif(a."owned/leased", 'O') AS leased,
    -- Set final commitment as D for dispositions
    (CASE
        WHEN a.u_f_use_code IS NULL OR a.u_f_use_code = ''
            THEN NULL
        ELSE 'D'
    END) AS finalcom,
    -- Parse use codes to determine agreement length
    (CASE
        WHEN
            split_part(cast(a.u_a_use_code AS text), '.', 1) = '1910'
            OR lpad(split_part(cast(a.primary_use_code AS text), '.', 1), 4, '0') = '1910'
            THEN 'L'
        WHEN
            split_part(cast(a.u_a_use_code AS text), '.', 1) = '1920'
            OR lpad(split_part(cast(a.primary_use_code AS text), '.', 1), 4, '0') = '1920'
            THEN 'S'
        WHEN
            split_part(cast(a.u_a_use_code AS text), '.', 1) = '1930'
            OR lpad(split_part(cast(a.primary_use_code AS text), '.', 1), 4, '0') = '1930'
            THEN 'M'
    END) AS agreement,
    -- Add coordinates, mappable flag, and geometry from geocode.py results
    b.x_coord AS xcoord,
    b.y_coord AS ycoord,
    b.latitude,
    b.longitude,
    (CASE
        WHEN b.longitude IS NOT NULL AND b.longitude <> ''
            THEN
                st_setsrid(
                    st_makepoint(cast(b.longitude AS double precision), cast(b.latitude AS double precision)),
                    4326
                )
    END) AS geom
FROM bbl_merge AS a
LEFT JOIN {{ source('recipe_sources', 'dcas_ipis_geocodes') }} AS b
    ON a.geo_bbl = b.input_bbl
-- DCAS's house number sometimes comes through Excel-damaged, e.g. "10-46"
-- becomes "Oct-46". ALTERNATE ADDRESS is house number + street and isn't
-- affected, so take the number from there when we can (#414)
CROSS JOIN
    LATERAL (
        SELECT
            (CASE
                WHEN
                    coalesce(trim(a.house_number), '') !~* (
                        '^([0-9]{1,2}-(jan|feb|mar|apr|may|jun|jul|aug|sep|oct|nov|dec)'
                        || '|(jan|feb|mar|apr|may|jun|jul|aug|sep|oct|nov|dec)-[0-9]{2})$'
                    )
                    THEN a.house_number
                WHEN
                    split_part(trim(a.alternate_address), ' ', 1) ~ '^[0-9]'
                    AND trim(a.alternate_address)
                    = split_part(trim(a.alternate_address), ' ', 1) || ' ' || trim(a.street_name)
                    THEN split_part(trim(a.alternate_address), ' ', 1)
            END) AS house_number
    ) AS hnum_source
CROSS JOIN
    LATERAL (
        SELECT
            (CASE
                WHEN hnum_source.house_number = '0' THEN NULL
                ELSE nullif(
                    ltrim(
                        ltrim(
                            regexp_replace(
                                replace(hnum_source.house_number, '&', ' AND '),
                                '[^a-zA-Z0-9 /-]+', '', 'g'
                            ),
                            '-'
                        ),
                        ' '
                    ),
                    ''
                )
            END) AS hnum
    ) AS hnum_clean
WHERE a.owner <> 'R'

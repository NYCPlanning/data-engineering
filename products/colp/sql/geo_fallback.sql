/*
DESCRIPTION:
    Finds a current tax lot for IPIS records whose BBL Geosupport can't geocode
    (mostly "TAX LOT NOT FOUND" for retired or merged lots), so they are kept in
    COLP instead of dropped.

    Tries, in order:
        1) address: the lot Geosupport 1B returned for the IPIS address (from geo_qaqc.py)
        2) dcas_xy: the MapPLUTO lot that the DCAS x/y point (EPSG:2263) falls in

    A fallback lot is only used if it's in PLUTO. The record's location is then
    PLUTO's point for that lot, so it's placed the same way as other COLP records.

    Also exported as a QAQC table so reviewers can see which records used it.

INPUTS:
    dcas_ipis_deduped (natural_key, bbl, house_number, street_name, x_coord, y_coord)
    geo_inputs (natural_key, geo_bbl)
    dcas_ipis_geocodes (input_bbl, longitude, msg)
    geo_qaqc (natural_key, bbl_1b, bill_bbl_1b)
    dcp_mappluto_wi (bbl, geom)
    dcp_pluto (bbl, xcoord, ycoord, latitude, longitude)

OUTPUTS:
    geo_fallback (
        * natural_key,
        ipis_bbl,
        house_number,
        street_name,
        geosupport_msg,
        address_bbl,
        dcas_xy_bbl,
        fallback_bbl,
        fallback_source,
        xcoord,
        ycoord,
        latitude,
        longitude
    )
*/

CREATE INDEX IF NOT EXISTS dcp_mappluto_wi_geom_idx ON dcp_mappluto_wi USING gist (geom);

DROP TABLE IF EXISTS geo_fallback;
WITH
not_geocoded AS (
    SELECT
        a.natural_key,
        a.bbl AS ipis_bbl,
        a.house_number,
        a.street_name,
        a.x_coord,
        a.y_coord,
        c.msg AS geosupport_msg
    FROM dcas_ipis_deduped AS a
    INNER JOIN geo_inputs AS b
        ON a.natural_key = b.natural_key
    INNER JOIN dcas_ipis_geocodes AS c
        ON b.geo_bbl = c.input_bbl
    WHERE c.longitude IS NULL OR c.longitude = ''
),

pluto_lots AS (
    SELECT
        cast(cast(cast(bbl AS numeric) AS bigint) AS text) AS bbl,
        cast(xcoord AS text) AS xcoord,
        cast(ycoord AS text) AS ycoord,
        cast(latitude AS text) AS latitude,
        cast(longitude AS text) AS longitude
    FROM dcp_pluto
    WHERE nullif(trim(cast(longitude AS text)), '') IS NOT NULL
),

-- 1) Lot from the IPIS address. Use the condo billing lot when there is one,
-- same as the main BBL path in create_colp.sql.
address_lots AS (
    SELECT DISTINCT ON (n.natural_key)
        n.natural_key,
        (CASE
            WHEN nullif(trim(q.bill_bbl_1b), '') IS NOT NULL AND q.bill_bbl_1b <> '0000000000'
                THEN q.bill_bbl_1b
            ELSE nullif(trim(q.bbl_1b), '')
        END) AS address_bbl
    FROM not_geocoded AS n
    INNER JOIN geo_qaqc AS q
        ON n.natural_key = q.natural_key
    WHERE nullif(trim(q.bbl_1b), '') IS NOT NULL
    ORDER BY n.natural_key
),

-- 2) Lot that the DCAS x/y falls in
dcas_points AS (
    SELECT
        natural_key,
        st_transform(
            st_setsrid(st_makepoint(cast(x_coord AS double precision), cast(y_coord AS double precision)), 2263),
            4326
        ) AS geom
    FROM not_geocoded
    WHERE
        x_coord ~ '^\s*[0-9.]+\s*$'
        AND y_coord ~ '^\s*[0-9.]+\s*$'
        AND cast(x_coord AS numeric) > 0
        AND cast(y_coord AS numeric) > 0
),

dcas_xy_lots AS (
    -- A point on a shared lot line can touch two lots; keep one
    SELECT DISTINCT ON (p.natural_key)
        p.natural_key,
        cast(cast(cast(l.bbl AS numeric) AS bigint) AS text) AS dcas_xy_bbl
    FROM dcas_points AS p
    INNER JOIN dcp_mappluto_wi AS l
        ON st_intersects(p.geom, l.geom)
    ORDER BY p.natural_key, l.bbl
),

candidates AS (
    SELECT
        n.*,
        a.address_bbl,
        x.dcas_xy_bbl,
        (CASE
            WHEN pa.bbl IS NOT NULL THEN 'address'
            WHEN px.bbl IS NOT NULL THEN 'dcas_xy'
        END) AS fallback_source,
        coalesce(pa.bbl, px.bbl) AS fallback_bbl,
        coalesce(pa.xcoord, px.xcoord) AS xcoord,
        coalesce(pa.ycoord, px.ycoord) AS ycoord,
        coalesce(pa.latitude, px.latitude) AS latitude,
        coalesce(pa.longitude, px.longitude) AS longitude
    FROM not_geocoded AS n
    LEFT JOIN address_lots AS a
        ON n.natural_key = a.natural_key
    LEFT JOIN dcas_xy_lots AS x
        ON n.natural_key = x.natural_key
    LEFT JOIN pluto_lots AS pa
        ON a.address_bbl = pa.bbl
    LEFT JOIN pluto_lots AS px
        ON x.dcas_xy_bbl = px.bbl
)

SELECT
    natural_key,
    ipis_bbl,
    house_number,
    street_name,
    geosupport_msg,
    address_bbl,
    dcas_xy_bbl,
    fallback_bbl,
    fallback_source,
    xcoord,
    ycoord,
    latitude,
    longitude
INTO geo_fallback
FROM candidates
WHERE fallback_bbl IS NOT NULL;

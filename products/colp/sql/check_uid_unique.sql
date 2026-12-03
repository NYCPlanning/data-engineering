/*
DESCRIPTION:
    Fails the build if natural_key or uid appears more than once in _colp.
    natural_key identifies a record and is used for joins inside the build.
    uid is a hash of the full record and is what we publish.

INPUTS:
    _colp
*/

DO $$
DECLARE
    duplicate_natural_keys integer;
    duplicate_uids integer;
BEGIN
    SELECT count(*) INTO duplicate_natural_keys
    FROM (
        SELECT natural_key
        FROM _colp
        GROUP BY natural_key
        HAVING count(*) > 1
    ) AS d;

    SELECT count(*) INTO duplicate_uids
    FROM (
        SELECT uid
        FROM _colp
        GROUP BY uid
        HAVING count(*) > 1
    ) AS d;

    IF duplicate_natural_keys > 0 OR duplicate_uids > 0 THEN
        RAISE EXCEPTION 'COLP has % duplicate natural_keys and % duplicate uids',
            duplicate_natural_keys, duplicate_uids;
    END IF;
END $$;

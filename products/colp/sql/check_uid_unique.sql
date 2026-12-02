/*
DESCRIPTION:
    Fails the build if any uid appears more than once in _colp.
    The uid is meant to identify one record and stay the same across releases.

INPUTS:
    _colp
*/

DO $$
DECLARE
    duplicate_uids integer;
BEGIN
    SELECT count(*) INTO duplicate_uids
    FROM (
        SELECT uid
        FROM _colp
        GROUP BY uid
        HAVING count(*) > 1
    ) AS d;

    IF duplicate_uids > 0 THEN
        RAISE EXCEPTION 'COLP has % duplicate uids', duplicate_uids;
    END IF;
END $$;

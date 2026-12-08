-- Assign rectype (facility / program / other): the subgroup's default from
-- lookup_classification, unless factype_rectype_overrides lists the factype.
-- A blank rectype yields NULL.

ALTER TABLE facdb ADD COLUMN IF NOT EXISTS rectype text;

-- Reset first so a standalone re-run is deterministic.
UPDATE facdb SET rectype = NULL;

UPDATE facdb
SET rectype = nullif(lower(c.rectype), '')
FROM lookup_classification AS c
WHERE facdb.facsubgrp = upper(c.facsubgrp);

UPDATE facdb
SET rectype = nullif(lower(o.rectype), '')
FROM factype_rectype_overrides AS o
WHERE facdb.factype = o.factype;

-- An AIMS record is the city building itself, so it's a facility whatever its
-- subgroup's default
UPDATE facdb
SET rectype = 'facility'
WHERE datasource = 'omb_aims_buildings';

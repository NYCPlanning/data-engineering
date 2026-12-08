DROP TABLE IF EXISTS lookup_boro;
CREATE TABLE lookup_boro (
    boro TEXT,
    boroname TEXT,
    borocode INTEGER
);
\COPY lookup_boro FROM 'facdb/data/lookup_boro.csv' DELIMITER ',' CSV HEADER;

-- Sources that are an agency's own list of its facilities. Their BIN, BBL and
-- address win over FacDB's geocoding, and they replace COLP's records of the
-- same property.
DROP TABLE IF EXISTS agency_facility_lists;
CREATE TABLE agency_facility_lists (source TEXT);
INSERT INTO agency_facility_lists VALUES
('acs_facilities'),
('dohmh_facilities'),
('dot_facilities'),
('dsny_facilities'),
('hra_facilities'),
('omb_aims_buildings');

DROP TABLE IF EXISTS manual_corrections;
CREATE TABLE manual_corrections (
    uid TEXT,
    field TEXT,
    old_value TEXT,
    new_value TEXT,
    note TEXT
);
\COPY manual_corrections FROM 'facdb/data/manual_corrections.csv' DELIMITER ',' CSV HEADER;

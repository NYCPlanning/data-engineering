/*
FLAG FUNCTIONS
*/
CREATE OR REPLACE FUNCTION flag_classb(stringy varchar)
RETURNS integer AS $$
	SELECT (stringy ~* 
    'ASSISTED LIVING|CORRECTIONAL|NURSING| MENTAL|DORMITOR|MILITARY|GROUP HOME|BARRACK')::integer;
$$ LANGUAGE sql;

CREATE OR REPLACE FUNCTION flag_senior_housing(stringy varchar)
RETURNS integer AS $$
	SELECT (stringy ~* 
    'SENIOR|ELDERLY| AIRS |A.I.R.S|CONTINUING CARE| SARA |S.A.R.A')::integer;
$$ LANGUAGE sql;

CREATE OR REPLACE FUNCTION flag_nycha(stringy varchar)
RETURNS integer AS $$
	SELECT (stringy ~* 
    'NYCHA|BTP|HOUSING AUTHORITY|NEXT GEN|NEXT-GEN|NEXTGEN')::integer;
$$ LANGUAGE sql;

/*
PHASING FUNCTIONS
*/
-- The newest year with a Q4 completion in dcp_housing. Phasing buckets count
-- from it, so a pinned recipe rebuilds the same numbers and the buckets line up
-- with the CPP windows, which use the same rule through cpp_latest_complete_year.
CREATE OR REPLACE FUNCTION latest_complete_year()
RETURNS numeric AS $$
	SELECT max(complete_year::numeric) FROM dcp_housing WHERE complete_qrtr LIKE '%Q4';
$$ LANGUAGE sql STABLE;

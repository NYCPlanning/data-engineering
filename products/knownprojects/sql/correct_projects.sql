/*
DESCRIPTION:
	Apply corrections contained in corrections_project to assign records_ids to different or
	new project_record_ids.

	Uses stored procedures assist in row-by-row operations and looping through
	the corrections file.

INPUTS:
	_project_record_ids
	corrections_project
OUTPUTS:
	_project_record_ids
*/


/*
Procedure to reassign a single record_id to a different or new project
*/
CREATE OR REPLACE PROCEDURE reassign_single_record(
    record_id text,
    record_id_match text
) AS $$
DECLARE
    new_project boolean;
BEGIN
	SELECT record_id_match IS NULL INTO new_project;
	
	-- Remove record_id from its existing project
	UPDATE _project_record_ids
	SET project_record_ids = array_remove(project_record_ids::text[], record_id::text)
	WHERE record_id=any(project_record_ids);
		
	IF NOT new_project THEN
		-- Add record_id to the project containing record_id_match
		UPDATE _project_record_ids
		SET project_record_ids = array_append(project_record_ids::text[], record_id) 
		WHERE record_id_match=any(project_record_ids);
		
	ELSE
		-- Add record_id to a new project
		INSERT INTO _project_record_ids(project_record_ids)
		VALUES(array_append(array[]::text[], record_id)); 
	END IF;
END
$$ LANGUAGE plpgsql;

/*
Procedure to reassign a multiple record_ids to a different or new project.
Works by calling reassign_single_record on the first in an array of record_ids
to reassign, then assigns subsequent record_ids to the same project as that
first record.
*/
CREATE OR REPLACE PROCEDURE reassign_multiple_records(
    record_id_array text ARRAY,
    record_id_match text
) AS $$
DECLARE
	_record_id text;
	_first_record_id text;
BEGIN
	SELECT record_id_array[1] INTO _first_record_id;
	
	-- Move first record_id, either to existing project or new project
	CALL reassign_single_record(_first_record_id, record_id_match);
	
	-- Remove first record_id from array, then loop through the remaining record_ids	
	record_id_array = array_remove(record_id_array, _first_record_id);
	
	<<reassign_remaining>>
	FOREACH _record_id IN ARRAY record_id_array LOOP
	    -- Add record_id to cluster containing record_id_match
		CALL reassign_single_record(_record_id, _first_record_id);
	END LOOP reassign_remaining;
	
END
$$ LANGUAGE plpgsql;

/*
Calls the above reassign functions, depending on whether the input for records
to reassign is a single record_id or a comma-separated list.
*/
CREATE OR REPLACE PROCEDURE apply_reassign(
    record_id text,
    record_id_match text
) AS $$
DECLARE
	_is_multiple boolean;
	_record_id_array text array;
BEGIN
	SELECT record_id LIKE '%,%' INTO _is_multiple;
	
	IF NOT _is_multiple THEN
		CALL reassign_single_record(record_id, record_id_match);

	ELSE
		SELECT string_to_array(REPLACE(record_id, ' ', ''), ',') INTO _record_id_array;
		CALL reassign_multiple_records(_record_id_array, record_id_match);
	END IF;
END
$$ LANGUAGE plpgsql;

/*
Combines the projects containing record_id (one record_id or a comma-separated
list) and record_id_match into a single project. Rebuilding from every matching
project, rather than updating one and deleting the other, keeps a combine of
records that already share a project from deleting it.
*/
CREATE OR REPLACE PROCEDURE apply_combine(
    record_id text,
    record_id_match text
) AS $$
DECLARE
    _records text[];
    new_record_ids text[];
BEGIN
	_records := string_to_array(REPLACE(record_id, ' ', ''), ',') || record_id_match;

	SELECT array_agg(DISTINCT rid)
	INTO new_record_ids
	FROM _project_record_ids b, unnest(b.project_record_ids::text[]) AS rid
	WHERE b.project_record_ids::text[] && _records;

	DELETE FROM _project_record_ids
	WHERE project_record_ids::text[] && _records;

	IF new_record_ids IS NOT NULL THEN
		INSERT INTO _project_record_ids(project_record_ids)
		VALUES (new_record_ids);
	END IF;
END
$$ LANGUAGE plpgsql;

/*
Loop through entire corrections_project table and
apply the appropriate correction. If action = 'combine', calls
apply_combine. If action = 'reassign', calls apply_reassign.
Every reassign runs before every combine, each group in file order, so when
rows disagree the later one wins.
*/
CREATE OR REPLACE PROCEDURE correct_project_record_ids() AS
$$
DECLARE 
    _record_id text;
    _record_id_match text;

BEGIN
	<<reassign>>
	FOR _record_id, _record_id_match IN (SELECT record_id, record_id_match FROM corrections_project WHERE action='reassign' ORDER BY file_row) LOOP
	    CALL apply_reassign(_record_id, _record_id_match);
	END LOOP reassign;
	
	<<combine>>
	FOR _record_id, _record_id_match IN (SELECT record_id, record_id_match FROM corrections_project WHERE action='combine' ORDER BY file_row) LOOP
	    CALL apply_combine(_record_id, _record_id_match);
	END LOOP combine;

    DELETE FROM _project_record_ids
    WHERE project_record_ids = '{}';
END;
$$ LANGUAGE plpgsql;

CALL correct_project_record_ids();

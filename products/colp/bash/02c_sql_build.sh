#!/bin/bash
source bash/config.sh

run_sql_file sql/_procedures.sql
dbt build --select tag:after_geocode
run_sql_file sql/create_colp.sql
# TEMPORARY (step 6a): copy of _colp before corrections, to compare with int__colp
run_sql_command "DROP TABLE IF EXISTS _colp_precorrection; CREATE TABLE _colp_precorrection AS SELECT * FROM _colp;"

run_sql_command "CALL apply_correction('_colp', '${BUILD_ENGINE_SCHEMA}', 'modifications');"
run_sql_file sql/set_uid.sql
run_sql_file sql/check_uid_unique.sql

echo "Generate output tables"
run_sql_file sql/export_colp.sql

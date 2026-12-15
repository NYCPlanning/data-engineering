#!/bin/bash
source bash/config.sh

run_sql_file sql/_procedures.sql
dbt build --select tag:after_geocode
# _colp is a copy of the dbt model int__colp. apply_correction (below) edits it in place.
# Temporary until apply_correction is ported to dbt.
run_sql_command "DROP TABLE IF EXISTS _colp CASCADE; CREATE TABLE _colp AS SELECT * FROM int__colp;"

run_sql_command "CALL apply_correction('_colp', '${BUILD_ENGINE_SCHEMA}', 'modifications');"
run_sql_file sql/set_uid.sql
run_sql_file sql/check_uid_unique.sql

echo "Generate output tables"
run_sql_file sql/export_colp.sql

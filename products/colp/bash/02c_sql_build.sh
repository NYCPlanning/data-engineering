#!/bin/bash
source bash/config.sh

run_sql_file sql/_procedures.sql
run_sql_file sql/clean_parcelname.sql
run_sql_file sql/geo_fallback.sql
run_sql_file sql/create_colp.sql

run_sql_command "CALL apply_correction('_colp', '${BUILD_ENGINE_SCHEMA}', 'modifications');"
run_sql_file sql/set_uid.sql
run_sql_file sql/check_uid_unique.sql

echo "Generate output tables"
run_sql_file sql/export_colp.sql

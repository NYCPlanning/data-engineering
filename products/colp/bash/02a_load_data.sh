#!/bin/bash
source bash/config.sh

# Load seeds via dbt
dbt deps
dbt seed --select usetype_mappings
dbt test --select "source:*"
dbt build --select staging
run_sql_file sql/load_modifications.sql
run_sql_file sql/dedupe_ipis.sql
run_sql_file sql/geo_inputs.sql

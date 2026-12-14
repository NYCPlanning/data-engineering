#!/bin/bash
source bash/config.sh

# Load seeds via dbt
dbt deps
dbt seed --full-refresh
dbt test --select "source:*"
dbt build --select staging intermediate
run_sql_file sql/geo_inputs.sql

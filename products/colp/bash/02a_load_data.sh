#!/bin/bash
source bash/config.sh

# Load seeds via dbt
dbt seed --select usetype_mappings

# Check IPIS and build the dbt models that read it. A swapped U-A/U-F file stops the build here (#3053).
dbt build --select source:recipe_sources.dcas_ipis+

run_sql_file sql/load_modifications.sql
run_sql_file sql/geo_inputs.sql

#!/bin/bash
source bash/config.sh

# Load seeds via dbt
dbt deps
dbt seed --full-refresh
dbt test --select "source:*"
dbt build --select staging intermediate --exclude tag:after_geocode

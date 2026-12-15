#!/bin/bash
source bash/config.sh

# The QAQC tables are dbt models now (models/product/qaqc). dbt builds them in 02c,
# together with everything else after geocoding.
echo "QAQC tables are built by dbt in 02c. Nothing to run here."

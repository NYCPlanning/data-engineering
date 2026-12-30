#!/bin/bash
source ../../bash/utils.sh
set_error_traps

# dbt packages are installed in the image; install them only when they're missing (local dev).
[ -d dbt_packages ] || dbt deps
dbt debug
dbt build

#!/bin/bash
source ../../bash/utils.sh
set_error_traps

dbt deps
dbt debug
dbt build

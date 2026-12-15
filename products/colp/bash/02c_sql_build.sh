#!/bin/bash
source bash/config.sh

# Everything after the Python geocoding step: int__colp, corrections, uid, the colp table
# and the correction logs.
dbt build --select tag:after_geocode

#!/bin/bash
source ../../bash/utils.sh
set_error_traps

# Load source data
rm -rf data
mkdir -p data

# This pinned version predates the ingest migration, so its geometry column isn't
# named geom. dcp_mappluto_wi loads from the pg_dump because bbl is null in every
# row of the 25v1.1 parquet.
run_sql_command "ALTER TABLE dcp_mappluto_wi RENAME COLUMN wkb_geometry TO geom;"

# download data/raw
# download data/corrections
python3 -m python.download

# extract data/raw -> SQL DB
python3 -m python.extractors esd_projects
python3 -m python.extractors edc_projects
python3 -m python.extractors edc_dcp_inputs
python3 -m python.extractors dcp_n_study
# There are no future neighborhood studies at the moment
# python3 -m python.extractors dcp_n_study_future
python3 -m python.extractors dcp_n_study_projected
python3 -m python.extractors hpd_rfp
python3 -m python.extractors dcp_planneradded
python3 -m python.extractors dcp_knownprojects
python3 -m python.extractors dcp_hudsonsquare

# Load corrections tables
run_sql_file sql/create_corrections.sql

echo
echo "data loading complate"
echo

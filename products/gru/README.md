# GRU QAQC

Automated checks on files the Geographic Research Unit (GRU) maintains, like PAD, address points and SAF. Each check either compares two files, or runs one file through the latest Geosupport release and keeps the records that fail.

Moved here from [db-gru-qaqc](https://github.com/NYCPlanning/db-gru-qaqc), since the checks depend on dcpy and are run from the QA app, which both live in this repo.

## Running a check

Normally from the GRU QAQC page of the QA app, which dispatches [`gru_qaqc.yml`](../../.github/workflows/gru_qaqc.yml) with the check name and a Geosupport version. What each check does is described on that page.

Each check is a script in `bash/`, named the same as the check. From this folder:

    ./gru.sh init
    ./gru.sh run <check> -i -p -e -u

The flags pick the stages: `-i` import source data, `-p` run the python script, `-e` export csvs to `output/`, `-u` upload them.

It needs a Geosupport install (the `nycplanning/build-geosupport` image has one) and a local postgres in `BUILD_ENGINE`.

## Outputs

Uploads go to the publishing store (`PUBLISHING_BUCKET`: `products` on Azure) under

    gru-qaqc/<geosupport version>/<check>/latest/
    gru-qaqc/<geosupport version>/<check>/<run date>/

On DigitalOcean the folder was `db-gru-qaqc`, the old repo's name. Azure has no `db-*` names:
copying it over (`python -m dcpy.gde migrate-do-to-azure copy --area publishing --dataset
db-gru-qaqc`) renames it to `gru-qaqc`, where the QA app reads.
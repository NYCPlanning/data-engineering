#!/bin/bash
# Point the AWS CLI at DigitalOcean Spaces (replaces the old `mc alias set spaces`)
export AWS_ENDPOINT_URL="$AWS_S3_ENDPOINT"
export AWS_DEFAULT_REGION="${AWS_DEFAULT_REGION:-us-east-1}"
# Newer AWS CLIs add checksums that DigitalOcean Spaces rejects
export AWS_REQUEST_CHECKSUM_CALCULATION=when_required
export AWS_RESPONSE_CHECKSUM_VALIDATION=when_required

DATE=$(date "+%Y-%m-%d")
VERSION=$DATE

# Get absolute paths for this script's and python folders
BASH_DIR="$(realpath -m "$(dirname "${BASH_SOURCE[0]}")")"
PYTHON_DIR="$(realpath -m "$BASH_DIR/../python")"

function set_env {
  export PATH=$PATH:$HOME/.local/bin
  for envfile in $@
  do
    if [ -f $envfile ]
      then
        export $(cat $envfile | sed 's/#.*//g' | xargs)
      fi
  done
}
set_env .env

function urlparse {
    proto="$(echo $1 | grep :// | sed -e's,^\(.*://\).*,\1,g')"
    url=$(echo $1 | sed -e s,$proto,,g)
    userpass="$(echo $url | grep @ | cut -d@ -f1)"
    BUILD_PWD=`echo $userpass | grep : | cut -d: -f2`
    BUILD_USER=`echo $userpass | grep : | cut -d: -f1`
    hostport=$(echo $url | sed -e s,$userpass@,,g | cut -d/ -f1)
    BUILD_HOST="$(echo $hostport | sed -e 's,:.*,,g')"
    BUILD_PORT="$(echo $hostport | sed -e 's,^.*:,:,g' -e 's,.*:\([0-9]*\).*,\1,g' -e 's,[^0-9],,g')"
    BUILD_DB="$(echo $url | grep / | cut -d/ -f2-)"
}

urlparse $BUILD_ENGINE

function import {
  local name=$1
  local version="${2:-}"  # if version not provided, set this var to empty string 
  if [[ -n $version ]]; then
          python3 "$PYTHON_DIR/import.py" $name --version $version
      else
          python3 "$PYTHON_DIR/import.py" $name
      fi
}

function CSV_export {
  psql $BUILD_ENGINE  -c "\COPY (
    SELECT * FROM $@
  ) TO STDOUT DELIMITER ',' CSV HEADER;" > $@.csv
}

function parse_flags {
  while [[ "$#" -gt 0 ]]; do
    case $1 in
        -i|--import) import_data=1 ;;
        -p|--python) python_script=1 ;;
        -u|--upload) upload_data=1 ;;
        -e|--export) export_data=1 ;;
        *) 
          echo 
          echo "Please enter valid flags: ./gru.sh run {{ name }} --import|-i --python|-p --export|-e --upload|-u"; 
          echo
          exit 1 ;;
    esac
    shift
  done
}

function get_geosupport_version {
  regex="version-(.*)_([0-9]+)\.([0-9]+)\/"

  cd $GEOFILES
  filename=$(pwd)

  if [[ $filename =~ $regex ]]
  then
    echo "${BASH_REMATCH[1]}"
  else
    echo "$GEOFILES doesn't match" 
  fi
}


# Outputs' folder in the publishing store, where the QA app reads them. DigitalOcean's results
# are under db-gru-qaqc/, the old repo's name; Azure has no db-* names, and the DigitalOcean copy
# renames that folder to this one (python -m dcpy.gde migrate-do-to-azure copy --area publishing
# --dataset db-gru-qaqc).
OUTPUT_ROOT=gru-qaqc

function Upload {
  local name=$1
  local version=$2
  local geosupport_version=$(get_geosupport_version)
  aws s3 rm --recursive s3://$PUBLISHING_BUCKET/$OUTPUT_ROOT/$geosupport_version/$name/$version/
  for file in $(ls output/$name)
  do
    filename=$(basename $file)
    aws s3 cp --acl public-read output/$name/$filename s3://$PUBLISHING_BUCKET/$OUTPUT_ROOT/$geosupport_version/$name/$version/$filename
  done
}

function record_version {
  local datasource="$1"
  local version="$2"
  psql $BUILD_ENGINE -q -c "
  DELETE FROM versions WHERE datasource = '$datasource';
  INSERT INTO versions VALUES ('$datasource', '$version');
  "
}

#!/bin/bash
set -e
source bash/config.sh
parse_flags $@


if [[ $import_data -eq 1 ]]; then
    geosupport_version=$(get_geosupport_version)
    saf_version=${geosupport_version^^}
    mkdir -p .library/datasets/dcp_saf && 
    (
    cd .library/datasets/dcp_saf
    aws s3 cp s3://edm-publishing/gru/dcp_saf/${saf_version}/dcp_saf.zip .
    unzip dcp_saf.zip
    record_version "SAF" "$saf_version"
    )
fi

if [[ $python_script -eq 1 ]]; then 
    echo "no python script to execute here ..."
fi 

function run {
    python -m python.saf-vs-pad $1 $2
    case "$2" in
        "1"  ) comp="GRID1G";;
        "1A" ) comp="PAD";;
        *    ) comp="GRID$2";;
    esac
    mkdir -p output/saf-vs-pad && (
        cd output/saf-vs-pad
        psql $BUILD_ENGINE -c "\copy (
        SELECT DISTINCT
            hnum, 
            sname, 
            borough, 
            b7sc, 
            geo_grc, 
            geo_reason_code, 
            geo_message
        from saf_$1_$2_pad
        ) TO stdout DELIMITER ',' CSV HEADER;" > ${1}_SAFs_vs_${comp}.csv
    )
}

if [[ $export_data -eq 1 ]]; then 
    # Execution
    run GN 1A &
    run GN 1R &
    run GN 1 &
    run RB 1A &
    run RB 1R &
    run RB 1 &
    wait
    echo "complete"
    (
        cd output/saf-vs-pad
        CSV_export versions
    )
fi

# Upload File
if [[ $upload_data -eq 1 ]]; then 
    Upload saf-vs-pad latest
    Upload saf-vs-pad $DATE
fi

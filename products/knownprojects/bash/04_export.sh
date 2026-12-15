#!/bin/bash
source ../../bash/utils.sh
set_error_traps

rm -rf output
mkdir -p output
(
    cd output

    csv_export source_data_versions
    cp ../build_metadata.json .

    echo "Export review tables"
    mkdir -p review
    (
        cd review
        # shapefiles have no list type, and GDAL 3.13+ fails rather than
        # dropping the record_id_input array column
        shp_export combined MULTIPOLYGON -mapFieldType StringList=String
        shp_export review_project MULTIPOLYGON
        shp_export review_dob MULTIPOLYGON

        run_sql_command "ALTER TABLE review_project DROP COLUMN geom;" &
        run_sql_command "ALTER TABLE review_dob DROP COLUMN geometry;" &
        run_sql_command "ALTER TABLE combined DROP COLUMN geom;"
        wait_for_jobs
        
        csv_export combined &
        csv_export review_project &
        csv_export review_dob &
        csv_export review_no_geometry &
        csv_export corrections_applied &
        csv_export corrections_not_applied &
        csv_export corrections_reference &
        csv_export corrections_dob_match &
        csv_export corrections_project &
        csv_export zap_record_ids &
        csv_export review_zap_projects &
        csv_export review_project_links &
        csv_export review_project_records &
        csv_export corrections_main
        wait_for_jobs
    )
    echo "Compress review folder"
    zip -r review.zip review/

    echo "Export SCA aggregation tables"
    mkdir -p sca_aggregation
    (
        cd sca_aggregation
        csv_export longform_csd_output &
        csv_export longform_es_zone_output &
        csv_export longform_subdist_output_cp_assumptions
        wait_for_jobs
    )
    echo "Compress SCA aggregation folder"
    zip -r sca_aggregation.zip sca_aggregation/

    echo "Export aggregation tables"
    mkdir -p aggregation
    (
        cd aggregation
        csv_export longform_ct_output
        csv_export future_units_by_ct
        csv_export longform_nta_output
        csv_export future_units_by_nta
        csv_export longform_cdta_output
        csv_export future_units_by_cdta
        csv_export longform_cd_output
        csv_export future_units_by_cd
        wait
    )
    echo "Compress aggregation folder"
    zip -r aggregation.zip aggregation/

    echo "Export CPP housing growth tables"
    mkdir -p cpp_housing_growth
    (
        cd cpp_housing_growth
        csv_export cpp_housing_growth_nta &
        csv_export cpp_housing_growth_cd &
        csv_export cpp_housing_growth_boro &
        csv_export cpp_housing_growth_layers
        wait_for_jobs
    )

    echo "Export summary tables"
    mkdir -p summary
    (   
        cd summary
        csv_export summary_record_phasing
        wait
    )

    echo "Exporting primary product table"
    tablename=kpdb
    geomtype=MULTIPOLYGON
    csv_export_drop_columns ${tablename} "'geometry'"
    shp_export ${tablename} ${geomtype}
    layername=${tablename}
    filename=$layername
    fgdb_export ${tablename} ${geomtype} ${filename} ${default_srs} ${layername}
)

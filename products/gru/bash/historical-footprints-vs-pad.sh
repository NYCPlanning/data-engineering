#!/bin/bash
set -e
source bash/config.sh
parse_flags $@

# Data loading
if [[ $import_data -eq 1 ]]; then 
    import doitt_buildingfootprints_historical & 
    import doitt_buildingfootprints
    wait
fi

# Execute
if [[ $python_script -eq 1 ]]; then 
    python -m python.historical-footprints-vs-pad
fi

# Export file
if [[ $export_data -eq 1 ]]; then 
    mkdir -p output/historical-footprints-vs-pad && (
        cd output/historical-footprints-vs-pad
        rm -f historical-footprints-vs-pad.zip
        CSV_export all_results_historicalfootprintbin_padbin
        CSV_export versions
    )
fi

# Upload File
if [[ $upload_data -eq 1 ]]; then 
    Upload historical-footprints-vs-pad latest
    Upload historical-footprints-vs-pad $DATE
fi

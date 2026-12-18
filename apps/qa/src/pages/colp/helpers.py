import pandas as pd
import streamlit as st

from dcpy.lifecycle.stores.models import ProductKey
from shared.utils.publishing import read_csv_cached

PRODUCT = "db-colp"


def get_data(product_key: ProductKey) -> dict[str, pd.DataFrame]:
    rv = {}

    def csv_from_DO(file):
        # Builds exported through lifecycle keep their files in dataset_files/;
        # older builds have them in qaqc/ at the root
        for folder in ("dataset_files/qaqc/", "qaqc/"):
            try:
                return read_csv_cached(product_key, folder + file)
            except FileNotFoundError:
                continue
        st.warning(f"{file} not found")

    rv["modified_names"] = csv_from_DO("ipis_modified_names.csv")
    rv["records_by_agency"] = csv_from_DO("records_by_agency.csv")
    rv["records_by_usetype"] = csv_from_DO("records_by_usetype.csv")
    rv["records_by_agency_usetype"] = csv_from_DO("records_by_agency_usetype.csv")

    rv["usetype_changes"] = csv_from_DO("usetype_changes.csv")

    rv["ipis_cd_errors"] = csv_from_DO("ipis_cd_errors.csv")
    rv["modifications_applied"] = csv_from_DO("modifications_applied.csv")
    rv["modifications_not_applied"] = csv_from_DO("modifications_not_applied.csv")
    rv["geospatial_check"] = csv_from_DO("geospatial_check.csv")
    rv["geo_fallback"] = csv_from_DO("geo_fallback.csv")
    rv["ipis_unmapped"] = csv_from_DO("ipis_unmapped.csv")

    return rv

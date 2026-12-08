import plotly.graph_objects as go
import streamlit as st

from dcpy.lifecycle.stores.models import ProductKey
from shared.components.dbt_tests import dbt_tests_report
from shared.constants import COLOR_SCHEME
from shared.utils.publishing import read_csv_cached
from shared.utils.source_report import get_source_data_versions_cached

PRODUCT = "db-zoningtaxlots"

ZONING_FIELD_CATEGORIES = {
    "Commercial Overlay": ["commercial_overlay_1", "commercial_overlay_2"],
    "Zoning Districts": [
        "zoning_district_1",
        "zoning_district_2",
        "zoning_district_3",
        "zoning_district_4",
    ],
    "Special Districts": [
        "special_district_1",
        "special_district_2",
        "special_district_3",
    ],
    "Other": ["zoning_map_code", "zoning_map_number", "limited_height_district"],
}
ZONING_FIELD_CATEGORIES["All"] = [
    field for fields in ZONING_FIELD_CATEGORIES.values() for field in fields
]

# Versions built before the switch to snake_case use the old column names
OLD_TO_NEW_COLUMNS = {
    "boroughcode": "borough_code",
    "taxblock": "tax_block",
    "taxlot": "tax_lot",
    **{field.replace("_", ""): field for field in ZONING_FIELD_CATEGORIES["All"]},
}


def output_report(product_key: ProductKey):
    def read_ztl_csv(file, **kwargs):
        # Builds exported through lifecycle keep their files in dataset_files/
        try:
            df = read_csv_cached(product_key, f"dataset_files/{file}", **kwargs)
        except FileNotFoundError:
            df = read_csv_cached(product_key, file, **kwargs)
        return df.rename(columns=OLD_TO_NEW_COLUMNS)

    bbldiff = read_ztl_csv(
        "qc_bbldiffs.csv",
        dtype=str,
        index_col=False,
    )
    bbldiff = bbldiff.fillna("NULL")
    qaqc_mismatch = read_ztl_csv(
        "qaqc_mismatch.csv",
        index_col=False,
    )
    qaqc_bbl = read_ztl_csv(
        "qaqc_bbl.csv",
        index_col=False,
    )
    qaqc_null = read_ztl_csv(
        "qaqc_null.csv",
        index_col=False,
    )

    # qaqc_bbl has one row, for this build against the dcp_zoningtaxlots it loaded
    [comparison] = qaqc_bbl[["version", "version_prev"]].to_dict("records")
    st.markdown(
        f"""
- build version: `{comparison["version"]}`
- compared to version: `{comparison["version_prev"]}` (the `dcp_zoningtaxlots` archive the build loaded)
"""
    )

    # SOURCE DATA REPORT  ====================================
    with st.expander("Source data versions", expanded=False):
        source_data_versions = get_source_data_versions_cached(product_key)
        st.table(source_data_versions)
    # SOURCE DATA REPORT  ====================================

    dbt_tests_report(product_key)

    # TOTAL QAQC DIFF BY BOROUGH =============================
    total_diff_by_borough = bbldiff.groupby(["borough_code"]).size().to_dict()
    st.header("Total BBL counts with value changes by borough")
    st.markdown(
        f"""
        Bronx: **{total_diff_by_borough.get("2", "0")}**

        Brooklyn: **{total_diff_by_borough.get("3", "0")}**

        Manhattan: **{total_diff_by_borough.get("1", "0")}**

        Queens: **{total_diff_by_borough.get("4", "0")}**
        
        Staten Island: **{total_diff_by_borough.get("5", "0")}**
        """
    )
    # TOTAL QAQC DIFF BY BOROUGH =============================

    # Aggregated QAQC MISMATCH ===============================
    total_mismatch = qaqc_mismatch[["version", "version_prev"]]
    total_mismatch["total difference"] = qaqc_mismatch[
        ZONING_FIELD_CATEGORIES["All"]
    ].sum(axis=1)

    st.header("Total BBL pairwise value mismatch by version")
    st.write(total_mismatch)
    st.write("Total number of BBLs that have differing values between versions")
    # Aggregated QAQC MISMATCH ===============================

    # PLOTTING FUNCTION ======================================
    def create_plot(df, group, key):
        # metric = st.radio(
        #     "Pick which metric you would like to see for the plot",
        #     ("raw counts", "raw counts - average"),
        #     key=key,
        # )
        fig = go.Figure()
        for i in group:
            fig.add_trace(
                go.Scatter(
                    x=df["version"],
                    y=df[i],
                    mode="lines",
                    name=i,
                    text=[f"count:{j}" for j in df[i]],
                )
            )
        fig.update_layout(
            template="plotly_white",
            xaxis=dict(title="Version"),
            yaxis=dict(title="Difference"),
            colorway=COLOR_SCHEME,
        )
        st.plotly_chart(fig)

    # PLOTTING FUNCTION ======================================

    # LINEGRAPH BY EACH BOUNDARY TYPE ========================
    st.header("BBL pairwise value mismatch by field category")
    change_by_category = qaqc_mismatch[["version", "version_prev"]]
    category = ["Commercial Overlay", "Zoning Districts", "Special Districts", "Other"]
    for cat in category:
        change_by_category[cat] = qaqc_mismatch[ZONING_FIELD_CATEGORIES[cat]].sum(
            axis=1
        )
    create_plot(change_by_category, category, key="cat")
    st.markdown(
        """
    This plot shows the total number of bbls with a value mismatch for different zoning field categories
    """
    )
    # LINEGRAPH BY EACH BOUNDARY TYPE ========================

    # Value to NULL Comparison ===============================
    st.header("BBL pairwise NULL to value and value to NULL counts")
    st.write(qaqc_null[["field", "value_to_null", "null_to_value"]])
    st.markdown(
        """
    - `value_to_null`: for given field, count of records with values in previous version and NULL in current version
    - `null_to_value`: for given field, count of records with NULL in previous version and values in current version
    """
    )
    # Value to NULL Comparison ===============================

    # BBL ADDED / REMOVED ====================================
    st.header("BBLs added/removed")
    create_plot(qaqc_bbl, ["added", "removed"], key="bbl")
    st.markdown(
        """
    - Number of new bbl added (in current version but not in previous version) 
    - Number of old bbl removed (in previous version but not in current version)
    """
    )
    # BBL ADDED / REMOVED ====================================

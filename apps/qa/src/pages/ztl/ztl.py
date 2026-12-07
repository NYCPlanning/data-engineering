import pandas as pd
import streamlit as st

from dcpy.lifecycle.builds import published
from shared.components import build_outputs, sidebar
from shared.components.sources_report import sources_report

from .components.outputs_report import PRODUCT, output_report

DATASET_REPO_URL = "https://github.com/NYCPlanning/data-engineering/"

pd.options.display.float_format = "{:.2f}%".format


def ztl():
    st.title("Zoning Tax Lots QA")
    col1, col2 = st.columns(2)
    col1.markdown(
        f"freshest published version: `{published.get_freshest_version(PRODUCT)}`"
    )
    col2.markdown(f"[Data Engineering github repo]({DATASET_REPO_URL})")

    report_type = st.sidebar.radio(
        "Select a report type",
        (
            "Outputs",
            "Sources",
        ),
    )
    product_key = sidebar.data_selection(PRODUCT, "Choose a version to QA")
    if not product_key:
        st.header("Select a version.")
    else:
        build_outputs.data_directory_link(product_key)

        if report_type == "Sources":
            reference_product_key = sidebar.data_selection(
                PRODUCT, "Choose a version to compare to"
            )
            if not reference_product_key:
                st.header("Select a version to compare to.")
            else:
                sources_report(
                    product_key=product_key,
                    reference_product_key=reference_product_key,
                )
        elif report_type == "Outputs":
            output_report(product_key)
        else:
            raise KeyError(f"Invalid ZTL report type {report_type}")

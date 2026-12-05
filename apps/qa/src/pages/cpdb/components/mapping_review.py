import streamlit as st

from dcpy.lifecycle.stores.models import ProductKey

from .review_files import no_review_file, read_review_csv


def mapping_by_source(product_key: ProductKey):
    st.subheader("Projects by Geometry Source")
    st.markdown(
        """
        Each project counts under the source its geometry came from, or `none` when no source had one.
        `geometry_method` says how fixes are made: `dcp manual` and `dcp manual legacy` sources are fixed in `products/cpdb/seeds/dcp_manual_locations.csv`, agency sources by the agency, and `string match` sources by tuning the matching rules or with a manual location.
        """
    )
    name = "cpdb_mapping_summary_by_source"
    df = read_review_csv(product_key, name)
    if df is None:
        no_review_file(name)
        return
    st.dataframe(
        df[
            [
                "geometry_source_priority",
                "geometry_method",
                "geometry_source",
                "projects_total",
                "projects_mapped",
                "projects_geometry_removed",
                "projects_also_found_by_another_method",
                "planned_commitments_mapped",
            ]
        ],
        hide_index=True,
    )


def unresolved_manual_locations(product_key: ProductKey):
    st.subheader("Manual Locations That Didn't Resolve")
    st.markdown(
        """
        Rows in `products/cpdb/seeds/dcp_manual_locations.csv`, for projects still in the plan, whose BIN, BBL, or park ID matches nothing in this build's buildings, tax lots, or parks.
        Those projects fall back to their next geometry source. Fix or remove each row.
        """
    )
    name = "dcp_manual_locations_unresolved"
    df = read_review_csv(product_key, name)
    if df is None:
        no_review_file(name)
    elif df.empty:
        st.write("Every manual location resolved.")
    else:
        st.dataframe(df, hide_index=True)

def cpdb():
    import streamlit as st

    from shared.components import build_outputs, sidebar

    from .components.adminbounds import adminbounds
    from .components.agency_comparisons import agency_comparisons
    from .components.geometry_visualization_report import (
        geometry_visualization_report,
    )
    from .components.location_changes import lost_locations, newly_mapped
    from .components.mapping_review import (
        mapping_by_source,
        unresolved_manual_locations,
    )
    from .components.review_files import review_files
    from .components.withinNYC_check import withinNYC_check
    from .helpers import PRODUCT, get_data

    st.title("Capital Projects Database QA")

    staging_product_key = sidebar.data_selection(PRODUCT, "Choose a dataset for qa")
    reference_product_key = sidebar.data_selection(
        PRODUCT, "Choose a reference dataset"
    )
    agency_label = {"sagency": "Sponsoring Agency", "magency": "Managing Agency"}
    agency_type = st.sidebar.selectbox(
        "select an agency type",
        ["sagency", "magency"],
        format_func=lambda x: agency_label[x],
    )
    view_type = st.sidebar.selectbox(
        "select to view by number of projects or values of commitments in dollars",
        ["projects", "commitments"],
    )
    subcategory = st.sidebar.selectbox(
        "choose a subcategory or entire portfolio", ["all categories", "fixed assets"]
    )

    st.markdown(
        "Checks for a CPDB build, compared with a reference version. "
        "Start with **Mapping Review**: it lists the projects that need a look. "
        "**Review Files** at the bottom lists the build's files for a closer look."
    )
    with st.expander("About CPDB and these checks"):
        st.markdown(
            """
            CPDB covers the capital projects in OMB's Capital Commitment Plan, which comes out three times a year.
            DCP maps the projects from agency data, DCP's own locations, and matches between project descriptions and park or facility names.

            - **Mapped**: the project has a geometry.
            - **Project**: one FMS ID in the plan. A **commitment** is one planned contribution to a project's funding.
            - **Managing agency** runs the project. **Sponsoring agency** pays for it. They're often the same.
            - **Fixed assets** are projects tied to a place, like park improvements or sewer work. DCP sets the category from keywords in the description. The other categories are lump sum, and ITT, vehicles, and equipment.
            - [CPDB product page](https://github.com/NYCPlanning/data-engineering/wiki/Product:-CPDB) on the wiki.
            """
        )

    if not (staging_product_key and reference_product_key):
        st.info("Choose a dataset and a reference dataset in the sidebar.")
        return

    build_outputs.data_directory_link(staging_product_key)
    data = get_data(staging_product_key, reference_product_key)

    st.header("Mapping Review")
    mapping_by_source(staging_product_key)
    lost_locations(data)
    newly_mapped(data)
    unresolved_manual_locations(staging_product_key)
    withinNYC_check(data)

    agency_comparisons(
        data,
        agency_type=agency_type,
        agency_type_title=agency_label[agency_type],
        view_type=view_type,
        view_type_unit=(
            "Number of Projects"
            if view_type == "projects"
            else "Commitments Amount (USD)"
        ),
        subcategory=subcategory,
    )

    adminbounds(data)
    geometry_visualization_report(data)
    review_files(staging_product_key)

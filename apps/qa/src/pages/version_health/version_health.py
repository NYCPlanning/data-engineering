import streamlit as st


def version_health():
    from dcpy.lifecycle.scripts import version_health as check

    from .helpers import frames, products_frame

    st.title("Version health")
    st.markdown(
        "Datasets whose `latest` and `freshest` skip versions: ones no version scheme parses, "
        "or ones in a different scheme from the most recently archived version (or from the "
        "scheme its ingest template declares). Recipe inputs come first; an **unpinned** input "
        "is one planning resolves to its freshest version, and fails when that version has no "
        "file of the type the recipe asks for."
    )
    if not st.button("Run check"):
        st.caption(
            "Lists every dataset's versions in the recipes store, so it takes a moment."
        )
        return
    with st.spinner("Listing versions..."):
        report = check.check()

    inputs, others = frames(report)
    affected = sum(d.affects_recipes for d in report.datasets)
    gaps = sum(len(d.file_type_gaps) for d in report.datasets)
    summary = (
        f"{len(report.datasets)} of {report.checked} datasets skip versions, have none "
        f"eligible, or have a freshest version without the file type a recipe asks for "
        f"({gaps}, which fail planning); {affected} are unpinned recipe inputs."
    )
    (st.warning if affected or gaps else st.success)(summary)
    st.caption(
        "Listed from: "
        + ", ".join(f"{store} ({how})" for store, how in report.listings.items())
    )
    for w in report.warnings:
        st.warning(w)

    products = products_frame(report)
    st.subheader(f"Products with a version scheme ({len(products)})")
    st.caption(
        "Declared in each product's metadata (`version_scheme`, `cadence`). Publishing and "
        "planning refuse a version outside the scheme; off the cadence (an extra minor, a "
        "major past the cadence's) is allowed. A patch of a version on the cadence (26v2.1.1) "
        "isn't off it."
    )
    st.dataframe(products, hide_index=True)

    st.subheader(f"Recipe inputs ({len(inputs)})")
    st.dataframe(inputs, hide_index=True)
    st.subheader(f"Other datasets ({len(others)})")
    st.dataframe(others, hide_index=True)
    if report.missing:
        with st.expander(
            f"Recipe inputs with no versions in their store ({len(report.missing)})"
        ):
            st.write(", ".join(f"{d.source}/{d.key}" for d in report.missing))

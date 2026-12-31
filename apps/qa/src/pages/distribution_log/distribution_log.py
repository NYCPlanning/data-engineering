def distribution_log():
    import streamlit as st

    from dcpy.lifecycle import launch as lc

    from . import helpers

    st.title("Distribution Log")
    st.markdown(
        "What has gone out to destinations, newest first. Receipts are written after each "
        "successful push; a push that failed leaves none, so see the runs below for those."
    )

    st.subheader("Receipts")

    @st.cache_data(ttl=300, show_spinner="Reading receipts ...")
    def receipts():
        return helpers.receipts_frame(helpers.load_receipts())

    try:
        st.dataframe(receipts(), width="stretch", hide_index=True)
    except Exception as e:
        st.warning(f"Couldn't read the receipts: {e}")

    st.subheader("Distribute runs")
    try:
        backend = lc.get_backend()
        runs = backend.runs(job="distribute", limit=100)
    except Exception as e:
        st.warning(f"Couldn't read the distribute runs: {e}")
        return
    st.dataframe(
        helpers.runs_frame(runs),
        width="stretch",
        hide_index=True,
        column_config={"run": st.column_config.LinkColumn("Run", display_text="open")},
    )

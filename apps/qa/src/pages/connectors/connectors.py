import os

import streamlit as st

from .helpers import connectors_frame, failures_csv, hosts_frame, run_checks


def connectors():
    from dcpy.lifecycle import connectivity
    from dcpy.lifecycle.connector_registry import connectors as registry

    st.title("Connectors")
    st.markdown(
        "The connectors this app has registered, and the external hosts our ingest templates "
        "and distribution destinations reach. **Run checks** makes one cheap, read-only call "
        "to each connector, and DNS, TCP and HTTPS to each host, from wherever this app runs. "
        "A failure names the stage it failed at (dns, tcp, tls, http, list, ...)."
    )
    st.caption(f"Running commit: `{os.environ.get('GIT_SHA', 'unknown')}`")

    hosts = connectivity.source_hosts()
    left, right = st.columns(2)
    with left:
        st.subheader("Registered connectors")
        st.dataframe(connectors_frame(registry), hide_index=True)
    with right:
        st.subheader(f"Source hosts ({len(hosts)})")
        st.dataframe(hosts_frame(hosts), hide_index=True)

    if st.button("Run checks"):
        with st.spinner("Checking connectors and hosts..."):
            st.session_state["connectivity_results"] = run_checks(registry, hosts)

    results = st.session_state.get("connectivity_results")
    if results is None:
        return
    failed = results[results["status"] == "fail"]
    if len(failed):
        st.error(f"{len(failed)} of {len(results)} checks failed")
    else:
        st.success(f"All {len(results)} checks passed (or aren't implemented)")
    st.dataframe(results, hide_index=True)
    st.download_button(
        "Download failures (CSV)",
        failures_csv(results),
        file_name="connectivity_failures.csv",
        mime="text/csv",
        disabled=not len(failed),
    )

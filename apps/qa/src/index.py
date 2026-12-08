import importlib

import streamlit as st

import dcpy.gde

# DCP's connectors, version schemes and ingest groups. Idempotent: streamlit reruns this script.
dcpy.gde.setup()

from pages.launch import routes  # noqa: E402
from shared.constants import PAGES  # noqa: E402


def qa_app():
    """The QA app: its pages, picked from the sidebar, with ?page=<name> deep links."""
    st.sidebar.markdown(
        """
        <div style="margin-left: auto; margin-right: auto;">
        <img style='width:40%; margin: 0 auto 2rem auto;display:block;'
            src="https://raw.githubusercontent.com/NYCPlanning/logo/master/dcp_logo_772.png">
        </div>
        """,
        unsafe_allow_html=True,
    )

    page_list = list(PAGES.keys())

    # Seed the page picker from the URL once. Passing a changing `index` instead
    # makes Streamlit treat it as a new widget, so every other page switch was ignored.
    if "page" not in st.session_state:
        requested = st.query_params.get("page", "Home")
        st.session_state["page"] = requested if requested in page_list else "Home"

    name = st.sidebar.selectbox("Select a page to navigate to", page_list, key="page")
    st.query_params["page"] = name
    st.sidebar.divider()

    with st.spinner(f"Loading {name} ..."):
        dataset_module = importlib.import_module(f"pages.{PAGES[name]}.{PAGES[name]}")
        dataset_page = getattr(dataset_module, PAGES[name])
        dataset_page()


def run():
    st.set_page_config(page_title="Data Engineering QA", page_icon="📊", layout="wide")
    # The QA app at /, launching runs at /lifecycle and /lifecycle-<job>. Hidden: the QA app
    # keeps its own page picker, and the lifecycle pages draw their own sidebar.
    index_file, index_path, index_title = routes.INDEX
    st.navigation(
        [
            st.Page(qa_app, title="Data Engineering QA", default=True),
            st.Page(index_file, title=index_title, url_path=index_path),
            *(
                st.Page(file, title=job.capitalize(), url_path=path)
                for job, file, path in routes.JOB_PAGES
            ),
        ],
        position="hidden",
    ).run()


if __name__ == "__main__":
    run()

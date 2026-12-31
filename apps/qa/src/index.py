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
    # The QA app at /, the lifecycle pages at /lifecycle and /lifecycle-<job>.
    qa = st.Page(
        qa_app, title="Data Engineering QA", icon=":material/fact_check:", default=True
    )
    lifecycle = [
        st.Page(r.file, title=r.title, icon=r.icon, url_path=r.url_path)
        for r in [routes.INDEX, *routes.JOBS.values(), *routes.TOOLS.values()]
    ]
    pages = {routes.MENU_SECTION: lifecycle, "QA": [qa]}
    # Streamlit picks the page in st.navigation, so ask once to learn which page this is, then
    # again with the menu where that page wants it: Streamlit's sidebar menu on the lifecycle
    # pages, hidden on the QA app (its own page picker). The last call is the one that counts.
    page = st.navigation(pages, position="hidden")
    position = routes.nav_position(page.url_path)
    if position != "hidden":
        page = st.navigation(pages, position=position)
    page.run()


if __name__ == "__main__":
    run()

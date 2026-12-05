import pandas as pd
import streamlit as st

COLUMNS = {
    "maprojid": "maprojid",
    "magencyacr": "magencyacro",
    "descriptio": "description",
    "geomsource": "geomsource",
    "dataname": "dataname",
}


def _mapped(data: dict, prefix: str) -> pd.DataFrame:
    return (
        pd.concat(
            [
                data[f"{prefix}cpdb_dcpattributes_pts"],
                data[f"{prefix}cpdb_dcpattributes_poly"],
            ]
        )
        .drop(columns="geometry")[list(COLUMNS)]
        .rename(columns=COLUMNS)
    )


def _show(df: pd.DataFrame, what: str):
    if df.empty:
        st.write(f"No projects {what}.")
    else:
        st.write(f"{df.shape[0]} projects {what}.")
        st.dataframe(df.sort_values("maprojid"), hide_index=True)


def lost_locations(data: dict):
    st.subheader("Projects That Lost Their Location")
    st.markdown(
        """
        Projects still in the plan that were mapped in the reference version but aren't mapped in this one.
        The source that mapped them may have dropped them, their description may have changed, or a matching rule may have changed.
        To map one by hand, add a row to `products/cpdb/seeds/dcp_manual_locations.csv`.
        The description and source shown are from the reference version.
        """
    )
    current = set(_mapped(data, "")["maprojid"])
    in_plan = set(data["cpdb_projects"]["maprojid"])
    previous = _mapped(data, "pre_")
    _show(
        previous[
            previous["maprojid"].isin(in_plan) & ~previous["maprojid"].isin(current)
        ],
        "lost their location",
    )


def newly_mapped(data: dict):
    st.subheader("Projects Newly Mapped")
    st.markdown(
        """
        Projects that were in the reference version's plan but unmapped there, and are mapped in this one.
        Check that the location fits the description, especially for `Facilities database` and `Algorithm` sources, which come from name matching.
        Projects that are new to the plan aren't listed.
        """
    )
    previous = set(_mapped(data, "pre_")["maprojid"])
    in_previous_plan = set(data["pre_cpdb_projects"]["maprojid"])
    current = _mapped(data, "")
    _show(
        current[
            current["maprojid"].isin(in_previous_plan)
            & ~current["maprojid"].isin(previous)
        ],
        "are newly mapped",
    )

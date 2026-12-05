import pandas as pd
import streamlit as st


def lost_locations(data):
    st.subheader("Projects That Lost Their Location")
    st.markdown(
        """
        Projects still in the plan that were mapped in the reference version but aren't mapped in this one.
        The source that mapped them may have dropped them, their description may have changed, or a matching rule may have changed.
        To map one by hand, add a row to `products/cpdb/seeds/dcp_manual_locations.csv`.
        """
    )

    def mapped(prefix: str) -> pd.DataFrame:
        return pd.concat(
            [
                data[f"{prefix}cpdb_dcpattributes_pts"],
                data[f"{prefix}cpdb_dcpattributes_poly"],
            ]
        ).drop(columns="geometry")

    current = set(mapped("")["maprojid"])
    in_plan = set(data["cpdb_projects"]["maprojid"])
    previous = mapped("pre_")
    lost = previous[
        previous["maprojid"].isin(in_plan) & ~previous["maprojid"].isin(current)
    ][["maprojid", "magencyacr", "descriptio", "geomsource", "dataname"]].rename(
        columns={
            "magencyacr": "magencyacro",
            "descriptio": "previous_description",
            "geomsource": "previous_geomsource",
            "dataname": "previous_dataname",
        }
    )

    if lost.empty:
        st.write("No projects lost their location.")
    else:
        st.write(f"{lost.shape[0]} projects lost their location.")
        st.dataframe(lost.sort_values("maprojid"), hide_index=True)

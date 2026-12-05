import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

from shared.constants import COLOR_SCHEME

from ..helpers import (
    VIZKEY,
    get_commit_cols,
    get_diff_dataframe,
    get_map_percent_diff,
    sort_base_on_option,
)


def _horizontal_bars(difference, latest, previous, index_latest, index_previous):
    return go.Figure(
        [
            go.Bar(
                name="Difference",
                x=difference.values,
                y=difference.index,
                orientation="h",
            ),
            go.Bar(
                name="Latest Version",
                x=latest,
                y=index_latest,
                orientation="h",
                visible="legendonly",
            ),
            go.Bar(
                name="Previous Version",
                x=previous,
                y=index_previous,
                orientation="h",
                visible="legendonly",
            ),
        ]
    )


def agency_comparisons(
    data: dict,
    agency_type: str,
    agency_type_title: str,
    view_type: str,
    view_type_unit: str,
    subcategory: str,
):
    st.header(f"Agency Comparisons: {view_type_unit} by {agency_type_title}")
    st.markdown(
        f"Counts by {agency_type_title.lower()} for {subcategory}, from `analysis/cpdb_summarystats_{agency_type}.csv`. "
        "The sidebar switches agency type, projects or commitments, and all categories or fixed assets only."
    )

    df = data["cpdb_summarystats_" + agency_type].set_index(agency_type + "acro")
    df_pre = data["pre_cpdb_summarystats_" + agency_type].set_index(
        agency_type + "acro"
    )
    commit_cols = get_commit_cols(df)
    if view_type == "commitments":
        df, df_pre = df[commit_cols], df_pre[commit_cols]
    else:
        df, df_pre = df.drop(columns=commit_cols), df_pre.drop(columns=commit_cols)
    keys = VIZKEY[subcategory][view_type]

    st.subheader("Mapped and Unmapped, Latest Version")
    df_bar = sort_base_on_option(
        df, subcategory, view_type, map_option=0, ascending=False
    )
    fig = px.bar(
        df_bar,
        x=df_bar.index,
        y=keys["values"],
        labels=dict(sagencyacro="Sponsoring Agency", magencyacro="Managing Agency"),
        barmode="group",
        color_discrete_sequence=COLOR_SCHEME,
    )
    fig.update_yaxes(title=view_type_unit)
    fig.update_layout(legend_title_text="Variable")
    st.plotly_chart(fig)
    st.caption(
        "DPR, DEP, DOT, and DCAS usually have the most projects and the most money. "
        "Some agencies, like HPD, have few projects but large commitments."
    )

    st.subheader("Change Since the Reference Version")
    map_options = {0: f"all {view_type}", 1: f"mapped {view_type} only"}
    map_option = st.radio(
        label="Compare",
        options=[0, 1],
        format_func=lambda x: map_options.get(x),
        horizontal=True,
    )
    column = keys["values"][map_option]
    diff = sort_base_on_option(
        get_diff_dataframe(df, df_pre), subcategory, view_type, map_option=map_option
    )
    fig = _horizontal_bars(
        diff[column], df[column], df_pre[column], df.index, df_pre.index
    )
    fig.update_layout(barmode="group", height=1000, colorway=COLOR_SCHEME)
    fig.update_xaxes(title=f"{view_type_unit} ({map_options[map_option]})")
    fig.update_yaxes(title=agency_type_title)
    st.plotly_chart(fig)
    st.caption(
        "Big swings point to an agency or source dataset to look into: an agency with no mapped projects "
        "when it had some before, or a count that doubles or halves. "
        "Click Latest Version or Previous Version in the legend to show the totals."
    )

    st.subheader("Share Mapped, Change Since the Reference Version")
    diff_perc = get_map_percent_diff(df, df_pre, keys)
    fig = _horizontal_bars(
        diff_perc.diff_percent_mapped,
        diff_perc.percent_mapped,
        diff_perc.pre_percent_mapped,
        diff_perc.index,
        diff_perc.index,
    )
    fig.update_layout(height=1000, colorway=COLOR_SCHEME)
    fig.update_xaxes(title="Share mapped", tickformat=".1%")
    fig.update_yaxes(title=agency_type_title)
    st.plotly_chart(fig)
    st.caption(
        "The share mapped usually holds steady between versions. Look into big changes."
    )

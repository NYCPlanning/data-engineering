import marimo

__generated_with = "0.25.2"
app = marimo.App(width="medium")


@app.cell
def _():
    import textwrap

    import duckdb
    import geopandas as gpd
    import marimo as mo
    import matplotlib.pyplot as plt
    import pandas as pd
    import seaborn as sns
    import shapely
    from matplotlib.patches import Patch
    from matplotlib.ticker import FuncFormatter

    return FuncFormatter, Patch, duckdb, gpd, mo, pd, plt, shapely, sns, textwrap


@app.cell
def _(mo):
    mo.md("""
    # True Cost of Living and income

    Charts that put NYC's 2026 True Cost of Living (TCOL) report next to ACS income, exported as PNGs for
    Word. Each chart uses the report's own published figures and ACS income as published. Nothing here
    recomputes a TCOL rate.

    Every PNG is written to `data/exports/<style>/` when its cell runs, and shown below as exported. The
    style picker switches between this notebook's own style (`tcol_income`) and one modeled on OMB's
    Ten-Year Capital Strategy (`tycs_charts`, described in `notebooks/tycs_charts/README.md`).
    TCOL figures are in 2022 dollars and ACS income in 2024 dollars. Prices in the New York area rose 7.8%
    between the two (CPI-U), and the charts don't adjust for it.
    """)
    return


@app.cell
def _(mo):
    # run as a script with `-- --style tycs_charts` to export the other style
    _styles = {
        "TCOL report (tcol_income)": "tcol_income",
        "Ten-Year Capital Strategy (tycs_charts)": "tycs_charts",
    }
    style_picker = mo.ui.radio(
        options=_styles,
        value={folder: label for label, folder in _styles.items()}[
            mo.cli_args().get("style", "tcol_income")
        ],
        label="Chart style and export folder",
    )
    style_picker
    return (style_picker,)


@app.cell
def _(duckdb, mo):
    db_path = mo.notebook_dir().parent / "data" / "analysis_growth.duckdb"
    core_tables = [
        "dim_borough",
        "dim_city",
        "dim_nta",
        "dim_census_tract",
        "dim_community_district",
        "fact_census_tract_family_income",
        "dim_tcol_budget_component",
    ]
    # copy the core tables into memory and detach, so the notebook doesn't hold a lock that
    # blocks `dbt build`. Rerun this cell to pick up a new build.
    con = duckdb.connect()
    con.install_extension("spatial")
    con.load_extension("spatial")
    for _statement in [
        f"ATTACH '{db_path}' AS build (READ_ONLY)",
        *(
            f"CREATE TABLE {table} AS SELECT * FROM build.main.{table}"
            for table in core_tables
        ),
        "DETACH build",
    ]:
        con.execute(_statement)
    return (con,)


@app.cell
def _(FuncFormatter, mo, plt, sns, style_picker, textwrap):
    from types import SimpleNamespace

    from tycs_charts import tycs_style

    def _apply():
        # white background
        sns.set_theme(
            style="whitegrid",
            context="paper",
            font_scale=1.05,
            rc={
                "figure.facecolor": "white",
                "axes.facecolor": "white",
                "savefig.facecolor": "white",
                "axes.edgecolor": "#888888",
                "grid.color": "#e5e5e5",
                "text.parse_math": False,
            },
        )

    def _draw_text(fig, title, source, subtitle=None, notes=None, units=None):
        # title above and footer below the axes; bbox_inches="tight" grows the image to fit them,
        # so long notes never overlap the chart
        # wrapped by hand: matplotlib's wrap measures text outside the figure differently before saving
        heading = fig.text(
            0.01,
            1.01,
            textwrap.fill(subtitle, 112) if subtitle else "",
            ha="left",
            va="bottom",
            fontsize=9,
            color="#444444",
        )
        # the title sits just above the subtitle, whatever height it wraps to, so measure it first
        fig.canvas.draw()
        heading_top = (
            heading.get_window_extent().transformed(fig.transFigure.inverted()).y1
        )
        fig.text(
            0.01,
            heading_top + (0.01 if subtitle else 0),
            title,
            ha="left",
            va="bottom",
            fontsize=12,
            fontweight="bold",
        )
        fig.text(
            0.01,
            -0.01,
            "\n".join(
                textwrap.fill(line, 140)
                for line in ([f"Notes: {notes}"] if notes else []) + [source]
            ),
            ha="left",
            va="top",
            fontsize=7,
            color="#555555",
        )

    _palette = sns.color_palette("colorblind")
    style = {
        "tcol_income": SimpleNamespace(
            apply=_apply,
            draw_text=_draw_text,
            colors={
                "income": _palette[0],
                "cost": _palette[3],
                "resources": _palette[2],
                "muted": "#bdbdbd",
                "rule": "#555555",
                "header": "#262626",
                # map classes, low to high, then non-residential
                "nta_classes": ["#b2182b", "#ef8a62", "#fddbc7", "#4393c3", "#eeeeee"],
            },
            k_suffix="k",
            thousands=None,
        ),
        "tycs_charts": tycs_style,
    }[style_picker.value]
    style.apply()
    colors = style.colors
    k_suffix = style.k_suffix
    # dollar charts pass this as their units line; it's None in the style that writes "k" on each label
    thousands = style.thousands
    # Word's 6.5-inch text width
    page_width = 6.5
    export_dir = mo.notebook_dir().parent / "data" / "exports" / style_picker.value
    export_dir.mkdir(parents=True, exist_ok=True)

    def money(value, decimals=0):
        return f"${value / 1000:,.{decimals}f}{k_suffix}"

    dollars = FuncFormatter(lambda value, _: money(value))

    def finish(
        fig, export_dir, name, title, source, subtitle=None, notes=None, units=None
    ):
        """Title, subtitle, notes, and source on the figure itself, so the PNG stands alone in a document."""
        style.draw_text(fig, title, source, subtitle=subtitle, notes=notes, units=units)
        path = export_dir / f"{name}.png"
        fig.savefig(path, dpi=300, bbox_inches="tight", pad_inches=0.15)
        plt.close(fig)
        return mo.vstack([mo.image(path, width=650), mo.md(f"`{path.name}`")])

    tcol_source = "NYC True Cost of Living report (2026, 2022 data)"
    acs_source = "2020-2024 ACS"
    return (
        acs_source,
        colors,
        dollars,
        export_dir,
        finish,
        k_suffix,
        money,
        page_width,
        tcol_source,
        thousands,
    )


@app.cell
def _(mo):
    mo.md("""
    ## A. Income of families with children, against the median TCOL

    Share of families with children in each income range, with the borough's median TCOL and median
    resources for families with children as lines. Ranges are ACS's, merged to $25,000 steps except
    $150,000 to $200,000. Bars aren't split at the lines.
    """)
    return


@app.cell
def _(con):
    # ACS ranges merged into 8, about $25,000 wide
    range_bounds = [0, 25000, 50000, 75000, 100000, 125000, 150000, 200000]
    range_labels = [
        "<25k",
        "25-50k",
        "50-75k",
        "75-100k",
        "100-125k",
        "125-150k",
        "150-200k",
        "200k+",
    ]

    def range_index_sql(column):
        cases = " ".join(
            f"WHEN {column} < {high} THEN {index}"
            for index, high in enumerate(range_bounds[1:])
        )
        return f"CASE {cases} ELSE {len(range_bounds) - 1} END"

    def family_income_ranges(group_column, where="TRUE"):
        """Families with children by income range, for each value of a dim_census_tract column."""
        return con.sql(f"""
            SELECT
                tract.{group_column} AS area,
                {range_index_sql("income.income_low")} AS range_index,
                sum(income.families) AS families
            FROM fact_census_tract_family_income AS income
            INNER JOIN dim_census_tract AS tract USING (boroct2020)
            WHERE income.has_own_children AND {where}
            GROUP BY ALL
            ORDER BY area, range_index
        """).df()

    def line_position(value):
        """x position of a dollar value on the range axis, bars centered on 0, 1, 2, ..."""
        for index, low in enumerate(range_bounds):
            high = range_bounds[index + 1] if index + 1 < len(range_bounds) else None
            if high is None or value < high:
                # the top range has no upper bound: put the line just inside its left edge
                fraction = 0.08 if high is None else (value - low) / (high - low)
                return index - 0.5 + fraction

    return family_income_ranges, line_position, range_labels


@app.cell
def _(
    acs_source,
    colors,
    con,
    export_dir,
    family_income_ranges,
    finish,
    k_suffix,
    line_position,
    money,
    page_width,
    plt,
    range_labels,
    tcol_source,
    thousands,
):
    def _chart():
        boroughs = con.sql("""
            SELECT boro_name, tcol_families_with_children_median_cost AS cost,
                tcol_families_with_children_median_resources AS resources
            FROM dim_borough ORDER BY boro_code
        """).df()
        # the citywide panel uses Table 3's totals for families with children
        city = con.execute("""
            SELECT
                max(median_amount) FILTER (WHERE component = 'Total Cost') AS cost,
                max(median_amount) FILTER (WHERE component = 'Total Resources') AS resources
            FROM dim_tcol_budget_component
            WHERE broad_family_type = 'Adults under 65, with children'
        """).fetchall()[0]
        ranges = family_income_ranges("boro_name")
        city_ranges = ranges.groupby("range_index", as_index=False)["families"].sum()
        panels = [("New York City", city_ranges, city[0], city[1])] + [
            (
                row.boro_name,
                ranges[ranges.area == row.boro_name],
                row.cost,
                row.resources,
            )
            for row in boroughs.itertuples()
        ]

        # muted, so the cost and resources lines carry the comparison
        bar_color = colors["muted"]
        fig, axes = plt.subplots(2, 3, figsize=(page_width, 6.2), sharey=True)
        for ax, (name, data, cost, resources) in zip(axes.flat, panels):
            share = 100 * data.families / data.families.sum()
            ax.bar(data.range_index, share, width=0.85, color=bar_color)
            ax.axvline(line_position(cost), color=colors["cost"], linewidth=2)
            ax.axvline(
                line_position(resources),
                color=colors["resources"],
                linewidth=2,
                linestyle="--",
            )
            ax.set_title(
                f"{name}\nTCOL {money(cost)}, resources {money(resources)}",
                fontsize=8.5,
            )
            ax.set_xticks(
                range(len(range_labels)),
                [label.replace("k", k_suffix) for label in range_labels],
                rotation=60,
                fontsize=7,
            )
            ax.grid(axis="x", visible=False)
        for ax in axes[:, 0]:
            ax.set_ylabel("% of families with children")
        fig.legend(
            handles=[
                plt.Rectangle((0, 0), 1, 1, color=bar_color),
                plt.Line2D([], [], color=colors["cost"], linewidth=2),
                plt.Line2D(
                    [], [], color=colors["resources"], linewidth=2, linestyle="--"
                ),
            ],
            labels=[
                "Families by income",
                "Median TCOL",
                "Median TCOL resources",
            ],
            loc="upper center",
            ncol=3,
            fontsize=8,
            frameon=False,
            bbox_to_anchor=(0.5, 1),
        )
        fig.tight_layout(rect=(0, 0, 1, 0.96))
        return finish(
            fig,
            export_dir,
            "a_family_income_boroughs",
            "Income of families with children, against the cost of living",
            f"Sources: {acs_source} table B19131; {tcol_source}, Figure 7 (boroughs) and Table 3 (NYC).",
            subtitle="How families with children spread across income ranges, with lines at their median True Cost of "
            "Living (TCOL) threshold and median TCOL resources, which count benefits and tax credits.",
            notes="Income is from the American Community Survey (ACS), in 2024 dollars, for families with the "
            "householder's own children under 18. "
            "TCOL figures are in 2022 dollars, for families with children and no adults 65 and older. Income ranges "
            "are $25,000 wide except $150,000-200,000, and bars aren't split where a line crosses them.",
            units=thousands,
        )

    _chart()
    return


@app.cell
def _(con, mo):
    cdtas = dict(
        con.sql(
            "SELECT DISTINCT cdta_name, cdta2020 FROM dim_community_district WHERE cdta2020 IS NOT NULL ORDER BY 1"
        ).fetchall()
    )
    cdta_picker = mo.ui.dropdown(
        options=cdtas, value="BK03 Bedford-Stuyvesant", label="CDTA"
    )
    cdta_picker
    return (cdta_picker,)


@app.cell
def _(
    acs_source,
    cdta_picker,
    colors,
    con,
    export_dir,
    family_income_ranges,
    finish,
    k_suffix,
    line_position,
    money,
    page_width,
    plt,
    range_labels,
    tcol_source,
    thousands,
):
    def _chart(cdta):
        cdta_name = con.execute(
            "SELECT any_value(cdta_name) FROM dim_community_district WHERE cdta2020 = ?",
            [cdta],
        ).fetchall()[0][0]
        cost, resources, boro_name = con.execute(
            """
            SELECT tcol_families_with_children_median_cost, tcol_families_with_children_median_resources, boro_name
            FROM dim_borough
            WHERE boro_name = (SELECT any_value(boro_name) FROM dim_census_tract WHERE cdta2020 = ?)
            """,
            [cdta],
        ).fetchall()[0]
        data = family_income_ranges("cdta2020", f"tract.cdta2020 = '{cdta}'")
        share = 100 * data.families / data.families.sum()

        fig, ax = plt.subplots(figsize=(page_width, 4.1))
        ax.bar(
            data.range_index,
            share,
            width=0.85,
            color=colors["income"],
            alpha=0.85,
            label="Families with children by income, ACS (2024 $)",
        )
        ax.axvline(
            line_position(cost),
            color=colors["cost"],
            linewidth=2,
            label=f"{boro_name} median TCOL, {money(cost)} (2022 $)",
        )
        ax.axvline(
            line_position(resources),
            color=colors["resources"],
            linewidth=2,
            linestyle="--",
            label=f"{boro_name} median TCOL resources, {money(resources)} (2022 $)",
        )
        ax.set_xticks(
            range(len(range_labels)),
            [label.replace("k", k_suffix) for label in range_labels],
        )
        ax.set_ylabel("% of families with children")
        ax.grid(axis="x", visible=False)
        ax.legend(
            frameon=False,
            fontsize=8,
            loc="upper center",
            bbox_to_anchor=(0.5, -0.1),
            ncol=1,
        )
        fig.tight_layout()
        return finish(
            fig,
            export_dir,
            f"a_family_income_{cdta.lower()}",
            f"{cdta_name}\nIncome of families with children, against {boro_name}'s cost of living",
            f"Sources: {acs_source} table B19131, summed from census tracts; {tcol_source}, Figure 7.",
            notes=f"{int(data.families.sum()):,} families with the householder's own children under 18. The report has "
            f"no figures below the borough, so the lines are {boro_name}'s, for families with children and no adults 65 "
            "and older.",
            units=thousands,
        )

    _chart(cdta_picker.value)
    return


@app.cell
def _(mo):
    mo.md("""
    ## B. Borough cost, resources, and income

    The report's median TCOL and median resources for families with children, next to ACS median family
    income. The ACS median is for all families, with or without children, because ACS doesn't publish one
    median for all families with children.
    """)
    return


@app.cell
def _(
    acs_source,
    colors,
    con,
    dollars,
    export_dir,
    finish,
    money,
    page_width,
    plt,
    tcol_source,
    thousands,
):
    def _chart():
        data = con.sql("""
            SELECT boro_name, median_family_income_acs AS income,
                tcol_families_with_children_median_resources AS resources,
                tcol_families_with_children_median_cost AS cost
            FROM dim_borough
            UNION ALL BY NAME
            SELECT city_name AS boro_name, median_family_income_acs AS income,
                tcol_families_with_children_median_resources AS resources,
                tcol_families_with_children_median_cost AS cost
            FROM dim_city
            -- New York City last, so it plots on top
            ORDER BY boro_name = 'New York City', cost
        """).df()
        fig, ax = plt.subplots(figsize=(page_width, 4))
        y = range(len(data))
        ax.hlines(
            y,
            data[["income", "resources", "cost"]].min(axis=1),
            data[["income", "resources", "cost"]].max(axis=1),
            color="#cccccc",
            linewidth=2,
            zorder=1,
        )
        for column, marker, label in [
            ("income", "o", "Median family income"),
            ("resources", "D", "Median TCOL resources"),
            ("cost", "s", "Median TCOL"),
        ]:
            ax.scatter(
                data[column],
                y,
                s=60,
                marker=marker,
                color=colors[column],
                label=label,
                zorder=2,
            )
        for index, row in enumerate(data.itertuples()):
            ax.annotate(
                money(row.cost),
                (row.cost, index),
                xytext=(8, 0),
                textcoords="offset points",
                va="center",
                fontsize=7.5,
                color=colors["cost"],
            )
            ax.annotate(
                money(row.income),
                (row.income, index),
                xytext=(-8, 0),
                textcoords="offset points",
                va="center",
                ha="right",
                fontsize=7.5,
                color=colors["income"],
            )
        ax.set_yticks(list(y), data.boro_name)
        ax.get_yticklabels()[-1].set_fontweight("bold")
        ax.axhline(len(data) - 1.5, color="#999999", linewidth=0.6)
        ax.xaxis.set_major_formatter(dollars)
        ax.set_xlim(0, 230000)
        ax.grid(axis="y", visible=False)
        fig.legend(
            frameon=False,
            fontsize=8,
            loc="upper center",
            bbox_to_anchor=(0.5, 1),
            ncol=3,
        )
        fig.tight_layout(rect=(0, 0, 1, 0.92))
        return finish(
            fig,
            export_dir,
            "b_borough_cost_resources_income",
            "Cost of living and family income, citywide and by borough",
            f"Sources: {tcol_source}, Figure 7 (boroughs) and Table 3 (NYC); {acs_source}, via NYC Population "
            "FactFinder.",
            subtitle="The median True Cost of Living (TCOL) threshold and median TCOL resources for families with "
            "children, which count benefits and tax credits, next to median family income.",
            notes="Median family income is from the American Community Survey (ACS), in 2024 dollars, for all families. "
            "TCOL figures are in 2022 "
            "dollars, for families with children and no adults 65 and older.",
            units=thousands,
        )

    _chart()
    return


@app.cell
def _(mo):
    mo.md("""
    ## C. What the cost is made of, against income

    Citywide median cost by component for families with children. The report computes each component's
    median separately, so the components add up to less than the median total cost. Both are shown.
    Student debt and disability costs have a median of $0 for this family type and are left out.
    """)
    return


@app.cell
def _(
    acs_source,
    colors,
    con,
    dollars,
    export_dir,
    finish,
    money,
    page_width,
    plt,
    tcol_source,
    thousands,
):
    def _chart():
        components = con.sql("""
            SELECT component, component_kind, median_amount
            FROM dim_tcol_budget_component
            WHERE broad_family_type = 'Adults under 65, with children'
        """).df()
        parts = components[
            (components.component_kind == "cost")
            & (components.component != "Total Cost")
            & (components.median_amount > 0)
        ].sort_values("median_amount", ascending=False)
        total_cost = components.loc[
            components.component == "Total Cost", "median_amount"
        ].item()
        total_resources = components.loc[
            components.component == "Total Resources", "median_amount"
        ].item()
        boroughs = con.sql(
            "SELECT boro_name, median_family_income_acs FROM dim_borough ORDER BY median_family_income_acs"
        ).df()

        # one bar per row, labeled directly: components, their sum, then the report's totals
        rows = [
            *(
                (part.component, part.median_amount, colors["muted"])
                for part in parts.itertuples()
            ),
            ("Components summed", parts.median_amount.sum(), colors["muted"]),
            ("Median TCOL", total_cost, colors["cost"]),
            ("Median TCOL resources", total_resources, colors["resources"]),
        ]
        fig, (top, bottom) = plt.subplots(
            2,
            1,
            figsize=(page_width, 6.4),
            sharex=True,
            gridspec_kw={"height_ratios": [len(rows), len(boroughs)]},
        )
        y = list(range(len(rows) - 1, -1, -1))
        top.barh(y, [row[1] for row in rows], color=[row[2] for row in rows])
        for position, (_, value, _) in zip(y, rows):
            top.annotate(
                money(value, 1),
                (value, position),
                xytext=(4, 0),
                textcoords="offset points",
                va="center",
                fontsize=7.5,
            )
        top.set_yticks(y, [row[0] for row in rows], fontsize=8)
        # the rule sets the report's totals apart from the components
        top.axhline(2.5, color="#999999", linewidth=0.6)
        top.set_title(
            "TCOL, families with children, NYC (2022 $). Each component is its own median",
            fontsize=9,
            loc="left",
        )
        top.grid(axis="y", visible=False)

        bottom.barh(
            boroughs.boro_name,
            boroughs.median_family_income_acs,
            color=colors["income"],
        )
        bottom.axvline(total_cost, color=colors["cost"], linewidth=1.5, linestyle=":")
        for row in boroughs.itertuples():
            bottom.annotate(
                money(row.median_family_income_acs, 1),
                (row.median_family_income_acs, row.boro_name),
                xytext=(4, 0),
                textcoords="offset points",
                va="center",
                fontsize=7.5,
            )
        bottom.set_title(
            "Median family income, all families, ACS (2024 $). Dotted line: median TCOL",
            fontsize=9,
            loc="left",
        )
        bottom.xaxis.set_major_formatter(dollars)
        bottom.grid(axis="y", visible=False)
        bottom.set_xlim(0, 185000)
        fig.tight_layout(h_pad=2.5)
        return finish(
            fig,
            export_dir,
            "c_cost_components_and_income",
            "What the cost of living is made of, against what families earn",
            f"Sources: {tcol_source}, Table 3; {acs_source} (PFF mdfaminc).",
            notes="TCOL figures are for families with children and no adults 65 and older, citywide. Each component's "
            "median is computed separately, so they add up to less than the median total cost. Student debt and "
            "disability costs have a median of $0 for these families and are left out.",
            units=thousands,
        )

    _chart()
    return


@app.cell
def _(mo):
    mo.md("""
    ## D. NTA median family income as a share of the borough's median TCOL

    NTA median family income (all families) divided by the borough's median TCOL for families with
    children. 100% means the typical family earns what the typical family with children needs. It's a
    ratio of two medians for different families, not a rate.
    """)
    return


@app.cell
def _(
    Patch,
    acs_source,
    colors,
    con,
    export_dir,
    finish,
    gpd,
    page_width,
    plt,
    shapely,
    tcol_source,
):
    def _chart():
        data = con.sql("""
            SELECT
                nta.nta2020,
                nta.nta_type,
                nta.boro_name,
                nta.median_family_income_acs,
                nta.median_family_income_acs / borough.tcol_families_with_children_median_cost AS ratio,
                ST_AsWKB(nta.geom) AS wkb
            FROM dim_nta AS nta
            INNER JOIN dim_borough AS borough USING (boro_code)
        """).df()
        classes = list(
            zip(
                [
                    "Under 50%",
                    "50-75%",
                    "75-100%",
                    "100% or more",
                    "Non-residential",
                ],
                colors["nta_classes"],
            )
        )

        def classify(row):
            if (
                row.nta_type != "0"
                or row.median_family_income_acs != row.median_family_income_acs
            ):
                return classes[4][0]
            # PFF reports NTA medians of $200,000 or more as $200,000. Those count as 100% or more, which is
            # off only in Manhattan, for a true median between $200,000 and its $201,400 median TCOL.
            if row.median_family_income_acs >= 200000:
                return classes[3][0]
            return next(
                label
                for (label, _), high in zip(classes, [0.5, 0.75, 1.0, float("inf")])
                if row.ratio < high
            )

        data["class"] = data.apply(classify, axis=1)
        frame = gpd.GeoDataFrame(
            data.drop(columns="wkb"),
            geometry=shapely.from_wkb(data.wkb.map(bytes)),
            crs="EPSG:4326",
        ).to_crs("EPSG:2263")
        color_of = dict(classes)

        # the map fills the figure, sized to the city's own shape, so there's no blank margin around it
        x_min, y_min, x_max, y_max = frame.total_bounds
        pad = 0.02 * (x_max - x_min)
        x_min, y_min, x_max, y_max = x_min - pad, y_min - pad, x_max + pad, y_max + pad
        fig, ax = plt.subplots(
            figsize=(page_width, page_width * (y_max - y_min) / (x_max - x_min))
        )
        fig.subplots_adjust(left=0, right=1, bottom=0, top=1)
        ax.set_xlim(x_min, x_max)
        ax.set_ylim(y_min, y_max)
        frame.plot(
            ax=ax, color=frame["class"].map(color_of), edgecolor="white", linewidth=0.3
        )
        frame.dissolve("boro_name").boundary.plot(ax=ax, color="#555555", linewidth=0.8)
        ax.set_axis_off()
        counts = frame["class"].value_counts()
        # highest class on top, then non-residential
        legend_classes = [*classes[3::-1], classes[4]]
        legend = ax.legend(
            handles=[
                Patch(facecolor=color, edgecolor="#999999", label=label)
                for label, color in legend_classes
            ],
            frameon=False,
            fontsize=7.5,
            # centered in the open space west of the Bronx and Manhattan
            loc="upper left",
            bbox_to_anchor=(0.06, 0.87),
            title="Income as % of median TCOL (NTAs)",
            title_fontsize=8,
            alignment="left",
        )
        # a legend label is one text, so the counts are separate texts in a right-aligned column, ending
        # where the title ends (or past the longest label, if that's wider)
        fig.canvas.draw()
        to_figure = fig.transFigure.inverted()
        labels = legend.get_texts()
        count_texts = [
            fig.text(
                0, 0, f"({counts.get(label, 0)})", fontsize=7.5, ha="right", va="center"
            )
            for label, _ in legend_classes
        ]
        fig.canvas.draw()
        gap = 8 * fig.dpi / 72
        right = max(
            legend.get_title().get_window_extent().x1,
            *(
                label.get_window_extent().x1 + gap + count.get_window_extent().width
                for label, count in zip(labels, count_texts)
            ),
        )
        for label, count in zip(labels, count_texts):
            box = label.get_window_extent()
            count.set_position(to_figure.transform((right, (box.y0 + box.y1) / 2)))
        return finish(
            fig,
            export_dir,
            "d_nta_income_share_of_tcol_cost",
            "Typical family income as a share of the borough's cost of living",
            f"Sources: {acs_source}, via NYC Population FactFinder; {tcol_source}, Figure 7.",
            subtitle="Median family income in each Neighborhood Tabulation Area (NTA), as a percent of its borough's "
            "median True Cost of Living (TCOL) for families with children.",
            notes="The TCOL report sets a cost threshold for each family and has no figures below the borough. "
            "Each NTA is compared with its borough's median threshold for families with children and no adults 65 "
            "and older (2022 dollars). Income is from the American Community Survey (ACS), for all families (2024 "
            "dollars). The ACS reports any "
            "median of $200,000 or more as $200,000. Those 20 NTAs are shown as 100% or more, though in "
            "Manhattan the true share could be as low as 99%.",
        )

    _chart()
    return


@app.cell
def _(mo):
    mo.md("""
    ## E. The report's rates beside ACS income

    The report's share of people in families with children not meeting their threshold, next to ACS median
    family income. Both as published, side by side.
    """)
    return


@app.cell
def _(
    acs_source,
    colors,
    con,
    dollars,
    export_dir,
    finish,
    money,
    page_width,
    plt,
    tcol_source,
    thousands,
):
    def _chart():
        data = con.sql("""
            SELECT boro_name, tcol_pct_families_with_children_not_meeting AS rate, median_family_income_acs AS income
            FROM dim_borough ORDER BY rate
        """).df()
        fig, (left, right) = plt.subplots(1, 2, figsize=(page_width, 3.3), sharey=True)
        left.barh(data.boro_name, data.rate, color=colors["cost"])
        for row in data.itertuples():
            left.annotate(
                f"{row.rate:.1f}%",
                (row.rate, row.boro_name),
                xytext=(4, 0),
                textcoords="offset points",
                va="center",
                fontsize=7.5,
            )
        left.set_xlim(0, 100)
        left.set_title(
            "Not meeting TCOL threshold,\npeople in families with children (%)",
            fontsize=8.5,
            loc="left",
        )
        right.barh(data.boro_name, data.income, color=colors["income"])
        for row in data.itertuples():
            right.annotate(
                money(row.income, 1),
                (row.income, row.boro_name),
                xytext=(4, 0),
                textcoords="offset points",
                va="center",
                fontsize=7.5,
            )
        right.xaxis.set_major_formatter(dollars)
        right.set_xlim(0, 170000)
        right.set_title(
            "Median family income,\nall families, ACS (2024 $)",
            fontsize=8.5,
            loc="left",
        )
        for ax in (left, right):
            ax.grid(axis="y", visible=False)
        fig.tight_layout()
        return finish(
            fig,
            export_dir,
            "e_borough_rates_and_income",
            "Who falls short of the cost of living, and what families earn, by borough",
            f"Sources: {tcol_source}, Table 9; {acs_source} (PFF mdfaminc).",
            notes="The report compares each family's resources, including benefits, with its own threshold (2022 data). "
            "The ACS median covers all families.",
            units=thousands,
        )

    _chart()
    return


@app.cell
def _(mo):
    mo.md("""
    ## F. Housing, health care, and child care

    The report's median cost for each, next to a related citywide measure. The
    report has no access measures itself, so these come from the ACS and the NYC Comptroller.
    """)
    return


@app.cell
def _(
    acs_source,
    colors,
    con,
    export_dir,
    finish,
    page_width,
    pd,
    plt,
    tcol_source,
    textwrap,
):
    def _drivers():
        city = con.sql("""
            SELECT
                renter_households_rent_burdened_acs / renter_households_rent_share_computed_acs AS burdened,
                renter_households_severely_rent_burdened_acs / renter_households_rent_share_computed_acs AS severe,
                people_uninsured_acs / people_insurance_status_acs AS uninsured,
                median_family_income_acs AS income
            FROM dim_city
        """).fetchall()[0]
        cost = dict(
            con.sql("""
                SELECT component, median_amount FROM dim_tcol_budget_component
                WHERE broad_family_type = 'Adults under 65, with children'
            """).fetchall()
        )
        # NYC Comptroller, "Child Care Affordability and the Benefits of Universal Provision" (January 15, 2025):
        # "As of September 2024, only 29 percent or approximately 31,600 out of a total of 108,000 infant and
        # toddlers potentially eligible on the basis of income, received subsidized child care."
        subsidized_child_care = 0.29
        return pd.DataFrame(
            [
                (
                    "Housing",
                    cost["Housing"],
                    f"of renter households pay 30% or more of income in rent ({city[1]:.0%} pay 50% or more)",
                    city[0],
                    f"{acs_source} (PFF grpi30pl, grpi50pl)",
                ),
                (
                    "Health care",
                    cost["Health Care"],
                    "of people have no health insurance",
                    city[2],
                    f"{acs_source} (PFF nhins)",
                ),
                (
                    "Child care",
                    cost["Child Care"],
                    "of infants and toddlers eligible by income didn't receive subsidized child care (September 2024)",
                    1 - subsidized_child_care,
                    "NYC Comptroller, Child Care Affordability and the Benefits of Universal Provision (January 2025)",
                ),
            ],
            columns=[
                "Cost",
                "Median yearly cost in the TCOL, families with children (2022 $)",
                "Measure",
                "Citywide share",
                "Source",
            ],
        ).assign(
            **{
                "Share of NYC median family income": lambda frame: (
                    frame[
                        "Median yearly cost in the TCOL, families with children (2022 $)"
                    ]
                    / city[3]
                ).round(3)
            }
        )[
            [
                "Cost",
                "Median yearly cost in the TCOL, families with children (2022 $)",
                "Share of NYC median family income",
                "Citywide share",
                "Measure",
                "Source",
            ]
        ]

    drivers = _drivers()

    def _chart():
        fig, ax = plt.subplots(figsize=(page_width, 2.2))
        # the table spans the figure's full width, lined up with the title and notes
        fig.subplots_adjust(left=0.01, right=0.99, bottom=0, top=0.9)
        ax.set_axis_off()
        columns = [
            (0.0, "left"),
            (0.25, "right"),
            (0.42, "right"),
            (0.52, "right"),
            (0.53, "left"),
        ]
        # each share reads as one sentence with the group it's a share of, since every row has a different group
        headers = [
            (0.0, "left", "Cost"),
            (0.25, "right", "Median cost"),
            (0.42, "right", "Share of median\nfamily income"),
            (0.47, "left", "Related citywide measure"),
        ]
        for x, ha, label in headers:
            ax.text(
                x,
                0.95,
                label,
                ha=ha,
                va="bottom",
                fontsize=8.5,
                fontweight="bold",
                color=colors["header"],
                transform=ax.transAxes,
            )
        ax.plot(
            [0, 1],
            [0.93, 0.93],
            color=colors["rule"],
            linewidth=0.8,
            transform=ax.transAxes,
        )
        for index, row in enumerate(drivers.itertuples(index=False)):
            y = 0.82 - index * 0.3
            cells = [
                row[0],
                f"${row[1]:,.0f}",
                f"{row[2]:.0%}",
                f"{row[3]:.0%}",
                textwrap.fill(row[4], 50),
            ]
            for (x, ha), text in zip(columns, cells):
                ax.text(
                    x, y, text, ha=ha, va="top", fontsize=8.5, transform=ax.transAxes
                )
            if index < len(drivers) - 1:
                ax.plot(
                    [0, 1],
                    [y - 0.24, y - 0.24],
                    color="#dddddd",
                    linewidth=0.6,
                    transform=ax.transAxes,
                )
        return finish(
            fig,
            export_dir,
            "f_cost_drivers",
            "Three major costs for families with children in New York City",
            f"Sources: {tcol_source}, Table 3; {acs_source}, via NYC Population FactFinder; NYC Comptroller, Child "
            "Care Affordability and the Benefits of Universal Provision (January 2025).",
            notes="Median costs are from NYC's True Cost of Living (TCOL) report, for families with children and no adults 65 and older, in 2022 dollars. "
            "Share of median family income divides each cost by NYC's median family income for all families, from "
            "the American Community Survey (ACS), in 2024 dollars. "
            "Housing and health care are the report's two largest costs. Child care applies only to families with "
            "children. The child care measure counts subsidized care only.",
        )

    _chart()
    return (drivers,)


@app.cell
def _(mo):
    mo.md("""
    ## Chart data

    The numbers behind every chart, without geometry, as one Excel workbook for anyone who wants to make
    their own charts: NYC and the boroughs, the NTAs (with their CDTA, so CDTAs can be summed from NTAs), the
    TCOL cost components, and the cost drivers table. Family counts by income range add up. Medians don't.
    """)
    return


@app.cell
def _(con, drivers, export_dir, family_income_ranges, mo, pd, range_labels):
    def _ranges_wide(group_column):
        ranges = family_income_ranges(group_column)
        ranges["column"] = ranges.range_index.map(
            lambda index: f"Families with children, {range_labels[index]}"
        )
        return ranges.pivot(index="area", columns="column", values="families")[
            [f"Families with children, {label}" for label in range_labels]
        ]

    def _city_and_borough_ranges():
        wide = _ranges_wide("boro_name")
        wide.loc["New York City"] = wide.sum()
        return wide

    boroughs = (
        con.sql("""
            SELECT
                boro_name AS "Borough",
                tcol_families_with_children_median_cost AS "Median TCOL, families with children (2022 $)",
                tcol_families_with_children_median_resources AS "Median TCOL resources, families with children (2022 $)",
                tcol_pct_families_with_children_not_meeting AS "TCOL % of people in families with children not meeting threshold",
                tcol_pct_not_meeting AS "TCOL % of all residents not meeting threshold",
                median_family_income_acs AS "Median family income, all families, ACS (2024 $)",
                median_family_income_acs_moe AS "Median family income margin of error, ACS",
                round(renter_households_rent_burdened_acs / renter_households_rent_share_computed_acs, 3)
                    AS "Share of renter households paying 30%+ of income in rent, ACS",
                round(renter_households_severely_rent_burdened_acs / renter_households_rent_share_computed_acs, 3)
                    AS "Share of renter households paying 50%+ of income in rent, ACS",
                round(people_uninsured_acs / people_insurance_status_acs, 3) AS "Share of people uninsured, ACS"
            FROM (
                SELECT boro_code AS sort, boro_name, * EXCLUDE (boro_code, boro_name) FROM dim_borough
                -- citywide medians come from the city's own estimates, not the boroughs combined
                UNION ALL BY NAME
                SELECT 0 AS sort, city_name AS boro_name, * EXCLUDE (city_name) FROM dim_city
            )
            ORDER BY sort
        """)
        .df()
        .join(_city_and_borough_ranges(), on="Borough")
    )
    ntas = (
        con.sql("""
            SELECT
                nta.nta2020 AS "NTA",
                nta.nta_name AS "NTA name",
                nta.cdta2020 AS "CDTA",
                nta.boro_name AS "Borough",
                nta.nta_type_name AS "NTA type",
                round(nta.median_family_income_acs) AS "Median family income, all families, ACS (2024 $)",
                round(nta.median_family_income_acs_moe) AS "Median family income margin of error, ACS",
                nta.median_family_income_acs >= 200000 AS "Median income reported as $200,000 (true median is $200,000 or more)",
                borough.tcol_families_with_children_median_cost AS "Borough median TCOL, families with children (2022 $)",
                round(nta.median_family_income_acs / borough.tcol_families_with_children_median_cost, 3)
                    AS "Median family income as share of borough median TCOL",
                nta.families_with_children_acs AS "Families with children, ACS",
                round(nta.families_with_children_below_tcol_median_cost_acs)
                    AS "Families with children below borough median TCOL, ACS (estimate, not a TCOL rate)"
            FROM dim_nta AS nta
            INNER JOIN dim_borough AS borough USING (boro_code)
            ORDER BY nta.nta2020
        """)
        .df()
        .join(_ranges_wide("nta2020"), on="NTA")
    )
    components = con.sql("""
        SELECT
            broad_family_type AS "Family type",
            component AS "Component",
            component_kind AS "Kind",
            median_amount AS "Median (2022 $)"
        FROM dim_tcol_budget_component
        ORDER BY broad_family_type, component_kind, median_amount DESC
    """).df()

    workbook = export_dir / "tcol_income_chart_data.xlsx"
    with pd.ExcelWriter(workbook) as writer:
        boroughs.to_excel(writer, sheet_name="NYC and boroughs", index=False)
        ntas.to_excel(writer, sheet_name="NTAs", index=False)
        components.to_excel(writer, sheet_name="TCOL components", index=False)
        drivers.to_excel(writer, sheet_name="Cost drivers", index=False)
    mo.md(
        f"`{workbook.name}`: NYC and {len(boroughs) - 1} boroughs, {len(ntas)} NTAs, {len(components)} TCOL "
        f"component rows, {len(drivers)} cost drivers."
    )
    return


if __name__ == "__main__":
    app.run()

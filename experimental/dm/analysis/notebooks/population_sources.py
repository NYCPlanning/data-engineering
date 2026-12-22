import marimo

__generated_with = "0.18.4"
app = marimo.App(width="medium")


@app.cell
def _():
    import datetime as dt
    import textwrap

    import duckdb
    import marimo as mo
    import matplotlib.pyplot as plt
    import numpy as np
    import seaborn as sns
    from matplotlib.ticker import FuncFormatter

    return FuncFormatter, dt, duckdb, mo, np, plt, sns, textwrap


@app.cell
def _(mo):
    mo.md("""
    # Citywide population, by source

    Population of the city and each borough from the 2000, 2010, and 2020 censuses and the Census Bureau's population
    estimates. Since 2020, a gray range shows how far estimates the same time after a census were off in the 2000s
    and 2010s, carried to the end of 2026. Experimental.
    """)
    return


@app.cell
def _(duckdb, mo):
    db_path = mo.notebook_dir().parent / "data" / "analysis_growth.duckdb"
    export_dir = mo.notebook_dir().parent / "data" / "exports" / "population"
    export_dir.mkdir(parents=True, exist_ok=True)
    # read and close, so the notebook doesn't hold a lock that blocks `dbt build`
    with duckdb.connect(str(db_path), read_only=True) as _con:
        _boroughs = _con.sql("""
            SELECT boro_code, boro_name, population_2000_census, population_2010_census, population_2020_census
            FROM dim_borough
            ORDER BY boro_code
        """).fetchall()
        _estimates = _con.sql("""
            SELECT boro_code, estimate_year, population_estimate, postcensal_estimate
            FROM fact_borough_population_estimate
            ORDER BY estimate_year
        """).fetchall()
        _city_censuses = _con.sql("""
            SELECT census_year, population
            FROM fact_city_census_year
            WHERE census_year >= 2000
            ORDER BY census_year
        """).fetchall()
        # how far past estimates were off, by years since the census, keyed by boro_code (0 for the city)
        _drift = _con.sql("""
            SELECT geoid::integer, years_since_census, drift_share
            FROM int_area_population_estimate_drift
            ORDER BY years_since_census
        """).fetchall()

    # each area: its census counts as (year, population) and its estimates as (year, population, postcensal)
    areas = {
        "New York City": {
            "censuses": _city_censuses,
            "drift": [(_t, _share) for _code, _t, _share in _drift if _code == 0],
            "estimates": [
                (
                    _year,
                    sum(_row[2] for _row in _estimates if _row[1] == _year),
                    sum(_row[3] for _row in _estimates if _row[1] == _year)
                    if all(
                        _row[3] is not None for _row in _estimates if _row[1] == _year
                    )
                    else None,
                )
                for _year in sorted({_row[1] for _row in _estimates})
            ],
        }
    }
    for _code, _name, _c2000, _c2010, _c2020 in _boroughs:
        areas[_name] = {
            "censuses": [(2000, _c2000), (2010, _c2010), (2020, _c2020)],
            "drift": [(_t, _share) for _geo, _t, _share in _drift if _geo == _code],
            "estimates": [
                (_row[1], _row[2], _row[3]) for _row in _estimates if _row[0] == _code
            ],
        }
    return areas, export_dir


@app.cell
def _(dt, np):
    range_end = dt.date(2026, 12, 31)

    def years_since_census(date):
        _census = dt.date(date.year // 10 * 10, 4, 1)
        return (date - _census).days / 365.25

    def drift_share_for(drift):
        """How far published estimates were off, as a share, at a given time since the census.

        drift is (years since census, share) from int_area_population_estimate_drift, interpolated from zero at the
        census.
        """
        _times = [_t for _t, _ in drift]
        _shares = [_share for _, _share in drift]

        def drift_share(date):
            return float(
                np.interp(years_since_census(date), [0.0] + _times, [0.0] + _shares)
            )

        return drift_share

    return drift_share_for, range_end


@app.cell
def _(FuncFormatter, drift_share_for, dt, plt, range_end, textwrap):
    colors = {"census": "#1a1a1a", "estimates": "#2166ac", "range": "#bdbdbd"}

    def draw_population(ax, area, label_size=8, marker_scale=1.0, baseline=0):
        """Draw an area's censuses, estimates, and the range since 2020. Returns the range's share at its end.

        Everything is drawn relative to baseline, so a baseline of the 2000 count draws change since 2000. Census
        labels always show counts.
        """
        _censuses, _estimates = area["censuses"], area["estimates"]
        drift_share = drift_share_for(area["drift"])
        _latest_year, _latest_population, _ = _estimates[-1]

        # the range starts at the 2020 count, follows each estimate since, then holds the latest estimate
        _points = (
            [(dt.date(2020, 4, 1), dict(_censuses)[2020])]
            + [
                (dt.date(_year, 7, 1), _population)
                for _year, _population, _ in _estimates
                if _year >= 2020
            ]
            + [(range_end, _latest_population)]
        )
        ax.fill_between(
            [_date for _date, _ in _points],
            [_value * (1 - drift_share(_date)) - baseline for _date, _value in _points],
            [_value * (1 + drift_share(_date)) - baseline for _date, _value in _points],
            color=colors["range"],
            alpha=0.5,
            linewidth=0,
            label="Range from past estimate errors",
        )
        # revised estimates are drawn darker than ones not yet checked against a census.
        # The lighter series starts at 2019 so the line stays continuous.
        for _first, _last, _alpha, _label in [
            (2000, 2019, 0.9, "Revised estimates"),
            (2019, 9999, 0.4, "Vintage 2025 estimates"),
        ]:
            _series = [
                (_year, _population)
                for _year, _population, _ in _estimates
                if _first <= _year <= _last
            ]
            ax.plot(
                [dt.date(_year, 7, 1) for _year, _ in _series],
                [_population - baseline for _, _population in _series],
                color=colors["estimates"],
                marker="o",
                markersize=3 * marker_scale,
                linewidth=1.5 * marker_scale,
                alpha=_alpha,
                label=_label,
                zorder=2 if _first == 2000 else 1.9,
            )
        ax.scatter(
            [dt.date(_year, 4, 1) for _year, _ in _censuses],
            [_population - baseline for _, _population in _censuses],
            color=colors["census"],
            marker="D",
            s=30 * marker_scale,
            zorder=5,
            label="Census",
        )
        for _year, _population in _censuses:
            ax.annotate(
                f"{_population / 1e6:.2f}M",
                (dt.date(_year, 4, 1), _population - baseline),
                textcoords="offset points",
                xytext=(0, 6),
                ha="center",
                fontsize=label_size,
            )
        ax.set_xlim(dt.date(1999, 7, 1), dt.date(2027, 6, 1))
        ax.set_xticks([dt.date(_year, 1, 1) for _year in range(2000, 2030, 5)])
        ax.xaxis.set_major_formatter(
            FuncFormatter(lambda _x, _: plt.matplotlib.dates.num2date(_x).year)
        )
        ax.set_xlabel(None)
        return drift_share(range_end), _latest_year, _latest_population

    def ordered_legend_handles(ax):
        _handles, _labels = ax.get_legend_handles_labels()
        _order = [3, 1, 2, 0]  # census, revised, vintage 2025, range
        return [_handles[_i] for _i in _order], [_labels[_i] for _i in _order]

    range_subtitle = "The gray range shows how far estimates were off in past decades, matched by years since the census."
    range_notes = [
        "Censuses count people on April 1. Estimates are for July 1.",
        "Estimates for 2000 to 2019 were revised to agree with the censuses before and after them. Estimates since"
        " 2020 haven't been checked against a census yet.",
        "Past estimate errors compare the Vintage 2009 and Vintage 2020 estimates with their revised values. The range"
        " uses the larger of the two. For example, the 2024 range comes from the 2004 and 2014 estimates.",
    ]
    sources = (
        "U.S. Census Bureau: 2000, 2010, and 2020 censuses (2010 via NYC Population FactFinder); county"
        " population estimates, 2000-2010 and 2010-2020 intercensal, and Vintages 2009, 2020, and 2025."
    )

    def footer(notes, width):
        """Notes and Sources paragraphs, wrapped by hand."""
        return "\n".join(
            [
                textwrap.fill("Notes: " + " ".join(notes), width),
                textwrap.fill("Sources: " + sources, width),
            ]
        )

    def add_title(fig, title, subtitle_artist):
        """Place the title just above the subtitle, measured after drawing."""
        fig.canvas.draw()
        _box = subtitle_artist.get_window_extent().transformed(
            fig.transFigure.inverted()
        )
        fig.text(
            _box.x0, _box.y1 + 0.01, title, fontweight="bold", fontsize=11, va="bottom"
        )

    return (
        add_title,
        draw_population,
        footer,
        ordered_legend_handles,
        range_notes,
        range_subtitle,
    )


@app.cell
def _(
    FuncFormatter,
    areas,
    draw_population,
    export_dir,
    mo,
    ordered_legend_handles,
    plt,
    range_notes,
    range_subtitle,
    add_title,
    footer,
    sns,
):
    sns.set_theme(style="whitegrid", context="paper", font_scale=1.05)
    fig, ax = plt.subplots(figsize=(6.5, 4.2), facecolor="white")
    _end_share, _latest_year, _latest_population = draw_population(
        ax, areas["New York City"]
    )
    ax.yaxis.set_major_formatter(FuncFormatter(lambda _y, _: f"{_y / 1e6:.1f}M"))
    ax.set_ylabel("Population")
    ax.legend(
        *ordered_legend_handles(ax),
        loc="upper center",
        bbox_to_anchor=(0.5, -0.08),
        ncol=2,
        fontsize=8,
        frameon=False,
    )
    _subtitle = ax.set_title(
        range_subtitle, loc="left", fontsize=8, color="#444444", pad=6
    )
    fig.text(
        0.01,
        0.0,
        footer(
            range_notes
            + [
                f"On December 31, 2026, the range is \u00b1{_end_share:.1%} "
                f"(\u00b1{round(_latest_population * _end_share, -3):,.0f})."
            ],
            118,
        ),
        fontsize=7,
        color="#555555",
        va="top",
        linespacing=1.4,
    )
    fig.tight_layout()
    add_title(fig, "New York City population, 2000 to 2026", _subtitle)
    fig.savefig(
        export_dir / "citywide_population_by_source.png", dpi=300, bbox_inches="tight"
    )
    mo.image(export_dir / "citywide_population_by_source.png", width=650)
    return


@app.cell
def _(
    FuncFormatter,
    areas,
    draw_population,
    export_dir,
    mo,
    ordered_legend_handles,
    plt,
    range_notes,
    range_subtitle,
    add_title,
    footer,
    sns,
):
    sns.set_theme(style="whitegrid", context="paper", font_scale=0.85)
    _fig, _axes = plt.subplots(2, 3, figsize=(6.5, 5.0), facecolor="white")
    # largest latest estimate first, so the city leads and the boroughs follow by size
    _ordered = sorted(
        areas.items(), key=lambda _item: _item[1]["estimates"][-1][1], reverse=True
    )
    for _ax, (_name, _area) in zip(_axes.flat, _ordered):
        _end_share, _, _ = draw_population(_ax, _area, label_size=6, marker_scale=0.6)
        # every panel shares one scale, so slopes compare. The first tick is a whole million, and the axis starts
        # 0.1 million under it, so data can dip that far below (the city's 2006 estimate is just under 8 million).
        _first_tick = ((_ax.dataLim.y0 + 0.1e6) // 1e6) * 1e6
        _ax.set_ylim(_first_tick - 0.1e6, _first_tick + 1.0e6)
        _ax.set_yticks([_first_tick + _i * 0.2e6 for _i in range(6)])
        _ax.yaxis.set_major_formatter(
            FuncFormatter(lambda _y, _: f"{_y / 1e6:.1f}M" if round(_y) else "0")
        )
        assert (
            _ax.get_ylim()[0] <= _ax.dataLim.y0 and _ax.dataLim.y1 <= _ax.get_ylim()[1]
        ), f"{_name} doesn't fit"
        _ax.set_title(_name, loc="left", fontsize=9, fontweight="bold")
        _ax.spines[:].set_visible(False)
        _ax.text(
            0.98,
            0.03,
            f"\u00b1{_end_share:.1%} by end of 2026",
            transform=_ax.transAxes,
            ha="right",
            fontsize=6,
            color="#555555",
        )
        _ax.set_xticks(_ax.get_xticks()[::2])
    _subtitle = _fig.text(
        0.01, 0.975, range_subtitle, fontsize=8, color="#444444", va="top"
    )
    _fig.legend(
        *ordered_legend_handles(_axes.flat[0]),
        loc="upper left",
        bbox_to_anchor=(0.0, 0.955),
        ncol=4,
        fontsize=7,
        frameon=False,
    )
    _fig.text(
        0.01,
        0.0,
        footer(range_notes, 125),
        fontsize=6.5,
        color="#555555",
        va="top",
        linespacing=1.4,
    )
    _fig.tight_layout(rect=(0, 0, 1, 0.91))
    add_title(
        _fig, "Population of New York City and its boroughs, 2000 to 2026", _subtitle
    )
    _fig.savefig(
        export_dir / "borough_population_by_source.png", dpi=300, bbox_inches="tight"
    )
    mo.image(export_dir / "borough_population_by_source.png", width=650)
    return


@app.cell
def _(
    FuncFormatter,
    areas,
    draw_population,
    export_dir,
    mo,
    ordered_legend_handles,
    plt,
    range_notes,
    range_subtitle,
    add_title,
    footer,
    sns,
):
    sns.set_theme(style="whitegrid", context="paper", font_scale=0.85)

    def format_change(_y, _):
        if round(_y) == 0:
            return "0"
        _sign = "+" if _y > 0 else "\u2212"
        if abs(_y) >= 1e6:
            return f"{_sign}{abs(_y) / 1e6:g}M"
        return f"{_sign}{abs(_y) / 1e3:,.0f}k"

    _fig, _axes = plt.subplots(2, 3, figsize=(6.5, 5.0), facecolor="white")
    _ordered = sorted(
        areas.items(), key=lambda _item: _item[1]["estimates"][-1][1], reverse=True
    )
    for _ax, (_name, _area) in zip(_axes.flat, _ordered):
        _end_share, _, _ = draw_population(
            _ax,
            _area,
            label_size=6,
            marker_scale=0.6,
            baseline=dict(_area["censuses"])[2000],
        )
        # the boroughs share one scale. The city's change is too large for it, so it gets its own.
        if _name == "New York City":
            _ax.set_ylim(-0.15e6, 1.1e6)
            _ax.set_yticks([_i * 0.25e6 for _i in range(5)])
        else:
            _ax.set_ylim(-0.15e6, 0.35e6)
            _ax.set_yticks([_i * 0.1e6 for _i in range(-1, 4)])
        assert (
            _ax.get_ylim()[0] <= _ax.dataLim.y0 and _ax.dataLim.y1 <= _ax.get_ylim()[1]
        ), f"{_name} doesn't fit"
        _ax.axhline(0, color="#555555", linewidth=0.8, zorder=1)
        _ax.yaxis.set_major_formatter(FuncFormatter(format_change))
        _ax.set_title(_name, loc="left", fontsize=9, fontweight="bold")
        _ax.spines[:].set_visible(False)
        _ax.text(
            0.98,
            0.03,
            f"\u00b1{_end_share:.1%} by end of 2026",
            transform=_ax.transAxes,
            ha="right",
            fontsize=6,
            color="#555555",
        )
        _ax.set_xticks(_ax.get_xticks()[::2])
    _subtitle = _fig.text(
        0.01,
        0.975,
        range_subtitle,
        fontsize=8,
        color="#444444",
        va="top",
    )
    _fig.legend(
        *ordered_legend_handles(_axes.flat[0]),
        loc="upper left",
        bbox_to_anchor=(0.0, 0.955),
        ncol=4,
        fontsize=7,
        frameon=False,
    )
    _fig.text(
        0.01,
        0.0,
        footer(range_notes, 125),
        fontsize=6.5,
        color="#555555",
        va="top",
        linespacing=1.4,
    )
    _fig.tight_layout(rect=(0, 0, 1, 0.91))
    add_title(
        _fig,
        "Population change since the 2000 census, New York City and its boroughs",
        _subtitle,
    )
    _fig.savefig(
        export_dir / "borough_population_change_since_2000.png",
        dpi=300,
        bbox_inches="tight",
    )
    mo.image(export_dir / "borough_population_change_since_2000.png", width=650)
    return


@app.cell
def _(FuncFormatter, add_title, dt, duckdb, export_dir, mo, plt, sns, textwrap):
    # One NTA's change since its 2010 census count. NTAs have no counts before 2010 on 2020 boundaries, and no
    # Census Bureau population estimates, so this shows the two censuses, DCP's housing-unit estimate since 2020, and
    # the latest ACS 5-year estimate, the figure Population FactFinder publishes.
    nta_code = "MN1203"
    with duckdb.connect(
        str(mo.notebook_dir().parent / "data" / "analysis_growth.duckdb"),
        read_only=True,
    ) as _con:
        _nta_name = _con.sql(
            f"SELECT nta_name FROM dim_nta WHERE nta2020 = '{nta_code}'"
        ).fetchall()[0][0]
        _censuses = _con.sql(
            f"""
            SELECT census_year, population FROM fact_area_census_year
            WHERE geography = 'nta' AND geoid = '{nta_code}' ORDER BY census_year
            """
        ).fetchall()
        _acs = _con.sql(
            f"""
            SELECT acs_middle_year, population, population_moe FROM fact_area_acs_year
            WHERE geography = 'nta' AND geoid = '{nta_code}' ORDER BY acs_end_year DESC LIMIT 1
            """
        ).fetchall()
        _modeled = _con.sql(
            f"""
            SELECT as_of_date, population_modeled, population_modeled_low, population_modeled_high,
                is_controlled_to_borough_estimate OR years_since_census = 0 AS is_controlled
            FROM fact_nta_population_modeled WHERE nta2020 = '{nta_code}' ORDER BY as_of_date
            """
        ).fetchall()
    _baseline = _censuses[0][1]

    sns.set_theme(style="whitegrid", context="paper", font_scale=1.05)
    _fig, _ax = plt.subplots(figsize=(6.5, 3.8), facecolor="white")
    _ax.axhline(0, color="#555555", linewidth=1, zorder=1)
    _ax.fill_between(
        [_row[0] for _row in _modeled],
        [_row[2] - _baseline for _row in _modeled],
        [_row[3] - _baseline for _row in _modeled],
        color="#d95f02",
        alpha=0.15,
        linewidth=0,
        zorder=1.5,
    )
    # solid through the dates controlled to the borough estimates, dashed where it's carried past the latest one
    _controlled = [_row for _row in _modeled if _row[4]]
    _carried = [_controlled[-1]] + [_row for _row in _modeled if not _row[4]]
    for _rows, _style, _label in [
        (_controlled, "-", "DCP estimate, with 90% range"),
        (_carried, "--", "Carried past the latest Census Bureau estimate"),
    ]:
        _ax.plot(
            [_row[0] for _row in _rows],
            [_row[1] - _baseline for _row in _rows],
            color="#d95f02",
            linestyle=_style,
            linewidth=1.6,
            label=_label,
            zorder=1.6,
        )
    _ax.errorbar(
        [dt.date(_year, 7, 1) for _year, _, _ in _acs],
        [_population - _baseline for _, _population, _ in _acs],
        yerr=[_moe for _, _, _moe in _acs],
        fmt="o",
        color="#2166ac",
        alpha=0.6,
        markersize=5,
        capsize=3,
        label="ACS 5-year estimate, with 90% margin of error",
        zorder=2,
    )
    _ax.scatter(
        [dt.date(_year, 4, 1) for _year, _ in _censuses],
        [_population - _baseline for _, _population in _censuses],
        marker="D",
        s=45,
        color="#1a1a1a",
        label="Census",
        zorder=3,
    )
    for _year, _population in _censuses:
        _ax.annotate(
            f"{_population:,}",
            (dt.date(_year, 4, 1), _population - _baseline),
            textcoords="offset points",
            xytext=(0, 8),
            ha="center",
            fontsize=8,
        )
    _ax.set_xlim(dt.date(2009, 1, 1), dt.date(2027, 1, 1))
    _ax.set_ylim(-6000, 6000)
    _ax.set_yticks(range(-6000, 6001, 2000))
    _ax.yaxis.set_major_formatter(
        FuncFormatter(
            lambda _y, _: (
                "0" if _y == 0 else f"{_y / 1000:+,.0f}k".replace("-", "\u2212")
            )
        )
    )
    _ax.xaxis.set_major_formatter(
        FuncFormatter(lambda _x, _: plt.matplotlib.dates.num2date(_x).year)
    )
    for _spine in _ax.spines.values():
        _spine.set_visible(False)
    _ax.legend(
        loc="upper center",
        bbox_to_anchor=(0.5, -0.08),
        ncol=2,
        fontsize=8,
        frameon=False,
    )
    _subtitle = _ax.set_title(
        f"Change from the April 1, 2010 census count of {_baseline:,}",
        loc="left",
        fontsize=8,
        color="#444444",
        pad=6,
    )
    _notes = (
        "Notes: Censuses count people on April 1. The DCP estimate splits the Census Bureau's July 1 borough "
        "estimates among NTAs by housing units, at the 2020 census's people per unit. After July 1, 2025, it follows "
        "housing alone. Its 90% range combines how far this split was off from 2010 to 2020 with how far past borough "
        "estimates were off. The ACS estimate covers 2020 to 2024 and is drawn at 2022. ACS margins of error cover "
        "sampling error only. For about 1 in 3 NTAs, ACS 2018-2022 differed from the 2020 census by more than its "
        "margin of error."
    )
    _sources = (
        "Sources: U.S. Census Bureau: 2010 census, via NYC Population FactFinder; 2020 census (redistricting data, "
        "tables P1, H1, and P5); county population estimates, Vintage 2025; American Community Survey 2020-2024 "
        "5-year estimates, table B01003, tract figures summed to the NTA. NYC Department of City Planning: Housing "
        "Database (completed units)."
    )
    _fig.text(
        0.01,
        0.0,
        textwrap.fill(_notes, 118) + "\n" + textwrap.fill(_sources, 118),
        fontsize=7,
        color="#555555",
        va="top",
        linespacing=1.4,
    )
    _fig.tight_layout()
    add_title(_fig, f"Population change since the 2010 census, {_nta_name}", _subtitle)
    _path = export_dir / f"nta_{nta_code.lower()}_population_change_since_2010.png"
    _fig.savefig(_path, dpi=300, bbox_inches="tight")
    mo.image(_path, width=650)
    return


if __name__ == "__main__":
    app.run()

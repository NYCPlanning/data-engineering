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

    # each area: its census counts as (year, population) and its estimates as (year, population, postcensal)
    areas = {
        "New York City": {
            "censuses": _city_censuses,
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

    def drift_share_for(estimates):
        """How far published estimates were off, as a share, at a given time since the census.

        Drift is the gap between each estimate as published before the next census and its revised value. At each
        time since the census, take the larger of the 2000s and 2010s gaps, starting from zero at the census.
        """
        _drift = [
            (
                round(years_since_census(dt.date(_year, 7, 1)), 2),
                abs(_population - _postcensal) / _population,
            )
            for _year, _population, _postcensal in estimates
            if _postcensal is not None
        ]
        _times = sorted({_t for _t, _ in _drift})
        _shares = [
            max(_share for _t, _share in _drift if _t == _time) for _time in _times
        ]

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
        drift_share = drift_share_for(_estimates)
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
        "U.S. Census Bureau: 2000, 2010, and 2020 censuses (2010 and 2020 via NYC Population FactFinder); county"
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


if __name__ == "__main__":
    app.run()

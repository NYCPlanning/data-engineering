"""Chart style modeled on OMB's Ten-Year Capital Strategy (TYCS). See README.md next to this file."""

import textwrap

import seaborn as sns
from matplotlib.lines import Line2D

blue = "#3363a7"
heading_blue = "#27539c"
text_color = "#231f20"

colors = {
    "income": blue,
    # the dark and light blues of the TYCS pie charts
    "cost": "#015796",
    "resources": "#8c8c8c",
    "muted": "#a8c7db",
    # map classes, low to high, then non-residential: darkest for the lowest class, a navy darker than any
    # TYCS blue, then the pie's dark blue, a step halfway to its light blue, and the light blue; a TYCS gray
    "nta_classes": ["#003660", "#015796", "#548fb8", "#a8c7db", "#c8c7c7"],
    "rule": heading_blue,
    "header": heading_blue,
}

# dollar labels drop the "k": a units line under the title says "($ in thousands)"
k_suffix = ""
thousands = "($ in thousands)"


def apply():
    sns.set_theme(
        style="ticks",
        context="paper",
        font_scale=1.05,
        rc={
            "font.family": "sans-serif",
            "font.sans-serif": ["Arial", "DejaVu Sans"],
            "figure.facecolor": "white",
            "axes.facecolor": "white",
            "savefig.facecolor": "white",
            "text.color": text_color,
            "axes.labelcolor": text_color,
            "xtick.color": text_color,
            "ytick.color": text_color,
            "axes.edgecolor": text_color,
            "axes.linewidth": 0.6,
            "axes.spines.top": False,
            "axes.spines.right": False,
            "axes.grid": True,
            "grid.color": "#d9d9d9",
            "grid.linewidth": 0.6,
            "text.parse_math": False,
        },
    )


def draw_text(fig, title, source, subtitle=None, notes=None, units=None):
    """Blue title over a blue rule, then the description and units line; notes and sources below."""
    heading = "\n".join(
        ([textwrap.fill(subtitle, 112)] if subtitle else [])
        + ([units] if units else [])
    )
    description = fig.text(
        0.01, 1.01, heading, ha="left", va="bottom", fontsize=9, color=text_color
    )
    # the rule and title sit just above the description, whatever height it wraps to
    fig.canvas.draw()
    top = description.get_window_extent().transformed(fig.transFigure.inverted()).y1
    # offsets in points, so spacing doesn't change with the figure's height
    points = 1 / 72 / fig.get_figheight()
    rule_y = top + (6 * points if heading else 0)
    fig.add_artist(
        Line2D(
            [0.01, 0.99],
            [rule_y, rule_y],
            transform=fig.transFigure,
            color=heading_blue,
            linewidth=1.2,
        )
    )
    fig.text(
        0.01,
        rule_y + 5 * points,
        title,
        ha="left",
        va="bottom",
        fontsize=13,
        fontweight="bold",
        color=heading_blue,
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

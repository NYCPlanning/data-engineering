import pandas as pd

from dcpy.lifecycle.scripts.version_health import (
    DatasetVersionHealth,
    VersionHealthReport,
)

COLUMNS = [
    "store",
    "dataset",
    "unpinned in",
    "pinned in",
    "scheme",
    "freshest",
    "skipped",
    "error",
]


def _row(d: DatasetVersionHealth) -> dict:
    return {
        "store": d.source,
        "dataset": d.key,
        "unpinned in": ", ".join(d.unpinned_in),
        "pinned in": ", ".join(d.pinned_in),
        "scheme": f"{d.scheme} (declared)" if d.declared else (d.scheme or ""),
        "freshest": d.freshest or "",
        "skipped": "; ".join(f"{v}: {why}" for v, why in sorted(d.skipped.items())),
        "error": d.error or "",
    }


def frames(report: VersionHealthReport) -> tuple[pd.DataFrame, pd.DataFrame]:
    """(recipe inputs, other datasets), each in the report's order."""
    inputs = [_row(d) for d in report.datasets if d.is_recipe_input]
    others = [_row(d) for d in report.datasets if not d.is_recipe_input]
    return pd.DataFrame(inputs, columns=COLUMNS), pd.DataFrame(others, columns=COLUMNS)

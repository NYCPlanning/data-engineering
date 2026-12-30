import pandas as pd

from dcpy.lifecycle.scripts.version_health import (
    DatasetVersionHealth,
    ProductVersionHealth,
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
    "missing file type",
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
        "missing file type": "; ".join(g.message for g in d.file_type_gaps),
        "error": d.error or "",
    }


def frames(report: VersionHealthReport) -> tuple[pd.DataFrame, pd.DataFrame]:
    """(recipe inputs, other datasets), each in the report's order."""
    inputs = [_row(d) for d in report.datasets if d.is_recipe_input]
    others = [_row(d) for d in report.datasets if not d.is_recipe_input]
    return pd.DataFrame(inputs, columns=COLUMNS), pd.DataFrame(others, columns=COLUMNS)


PRODUCT_COLUMNS = [
    "product",
    "scheme",
    "cadence",
    "published",
    "outside the scheme",
    "off the cadence",
    "error",
]


def _product_row(p: ProductVersionHealth) -> dict:
    return {
        "product": p.product,
        "scheme": p.scheme,
        "cadence": p.cadence or "",
        "published": p.published,
        "outside the scheme": ", ".join(p.outside_scheme),
        "off the cadence": ", ".join(p.off_grid),
        "error": p.error or "",
    }


def products_frame(report: VersionHealthReport) -> pd.DataFrame:
    """Products that declare a version_scheme, and their published versions."""
    return pd.DataFrame(
        [_product_row(p) for p in report.products], columns=PRODUCT_COLUMNS
    )

import pandas as pd

from dcpy.lifecycle.stores import publishing
from dcpy.lifecycle.stores.models import ProductKey
from shared.utils.publishing import read_csv_cached

PRODUCT = "db-facilities"
REPO_NAME = "data-engineering"
# CAPS's subgroup priorities, highest first. Builds before 27v1 don't have them.
PRIORITIES = ["High", "Medium", "Low"]


def filter_by_priority(df: pd.DataFrame, priority: str) -> pd.DataFrame:
    if "priority" not in df.columns or priority not in PRIORITIES:
        return df
    return df[df["priority"] == priority]


def group_priorities(df: pd.DataFrame, level: str) -> pd.Series:
    """The priorities in each group, highest first, like "High, Low"."""
    return df.groupby(level)["priority"].agg(
        lambda values: ", ".join(p for p in PRIORITIES if p in set(values))
    )


def get_latest_data(
    product_key: ProductKey,
) -> tuple[dict[str, dict[str, object]], pd.DataFrame, pd.DataFrame]:
    def read_csv(csv):
        return read_csv_cached(product_key, f"{csv}.csv")

    qc_diff = read_csv("qc_diff")
    qc_captype = read_csv("qc_captype")
    qc_classification = read_csv("qc_classification")
    qc_mapped = read_csv("qc_mapped")
    qc_operator = read_csv("qc_operator")
    qc_oversight = read_csv("qc_oversight")

    qc_tables = {
        "Facility subgroup classification": {
            "dataframe": qc_classification,
            "type": "dataframe",
        },
        "Operator": {
            "dataframe": qc_operator,
            "type": "dataframe",
        },
        "Oversight": {
            "dataframe": qc_oversight,
            "type": "dataframe",
        },
        "Capacity Types": {
            "dataframe": qc_captype,
            "type": "table",
        },
    }
    # Older builds don't export it
    if publishing.file_exists(product_key, "qc_agency_identifiers.csv"):
        qc_tables["Agency BINs and BBLs that disagree with Geosupport or PLUTO"] = {
            "dataframe": read_csv("qc_agency_identifiers"),
            "type": "dataframe",
        }
    return qc_tables, qc_diff, qc_mapped

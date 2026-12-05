import re

import pandas as pd
import streamlit as st

from dcpy.configuration import PUBLISHING_BUCKET
from dcpy.lifecycle.stores.models import ProductKey
from dcpy.utils import s3
from shared.utils.publishing import read_csv_cached

PRODUCT = "db-eddt"
assert PUBLISHING_BUCKET, "PUBLISHING_BUCKET must be defined"
BUCKET = PUBLISHING_BUCKET

# Builds write their CSVs to <version>/dataset_files/<category>/
DATA_FOLDER = "dataset_files"

demographic_categories = ["demographics", "economics"]

other_categories = [
    "housing_production",
    "housing_security",
    "quality_of_life",
]

geographies = ["citywide", "borough", "puma"]


def list_category_files(product_key: ProductKey, category: str) -> set[str]:
    return s3.get_filenames(BUCKET, f"{product_key.path}/{DATA_FOLDER}/{category}")


@st.cache_data
def get_demographics_data(
    product_key: ProductKey,
) -> dict[str, dict[str, dict[str, pd.DataFrame]]]:
    """Returns {category: {geography: {year: DataFrame}}} for demographics and economics."""
    data = {}
    for category in demographic_categories:
        category_data: dict[str, dict[str, pd.DataFrame]] = {
            geography: {} for geography in geographies
        }
        pattern = rf"^{category}_(\d{{4}})_({'|'.join(geographies)}).csv$"
        for file in sorted(list_category_files(product_key, category)):
            match = re.match(pattern, file)
            if not match:
                continue
            year, geography = match.groups()
            category_data[geography][year] = read_csv_cached(
                product_key, f"{DATA_FOLDER}/{category}/{file}"
            )
        data[category] = category_data
    return data


@st.cache_data
def get_other_data(
    product_key: ProductKey,
) -> dict[str, dict[str, pd.DataFrame | None]]:
    """Returns {category: {geography: DataFrame or None if the file is missing}}."""
    data = {}
    for category in other_categories:
        files = list_category_files(product_key, category)
        category_data: dict[str, pd.DataFrame | None] = {}
        for geography in geographies:
            file = f"{category}_{geography}.csv"
            category_data[geography] = (
                read_csv_cached(product_key, f"{DATA_FOLDER}/{category}/{file}")
                if file in files
                else None
            )
        data[category] = category_data
    return data


## essentially, check if string are equal other than change of numeric characters
def compare_header(left: str, right: str):
    if len(left) != len(right):
        return False
    for char1, char2 in zip(left, right):
        if char1 != char2 and not (char1.isdigit() and char2.isdigit()):
            return False
    return True


# desired output - columns in left not in right, columns in right not in left
def compare_columns(left: pd.DataFrame, right: pd.DataFrame, try_pairing: bool):
    dropped = [column for column in left.columns if column not in right.columns]
    added = [column for column in right.columns if column not in left.columns]
    union = [column for column in left.columns if column in right.columns]
    if not try_pairing:
        return dropped, added, union, []  ## todo this is not the most elegant
    else:
        paired_columns = []
        dropped_unpaired = []
        added_paired = set()
        for col in dropped:
            matches = [col2 for col2 in added if compare_header(col, col2)]
            if len(matches) > 0:
                paired_columns.append((col, matches))
                for match in matches:
                    added_paired.add(match)
            else:
                dropped_unpaired.append(col)
        added_unpaired = [col for col in added if col not in added_paired]
        return dropped_unpaired, added_unpaired, union, paired_columns

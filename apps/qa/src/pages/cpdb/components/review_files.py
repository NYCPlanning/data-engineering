import pandas as pd
import streamlit as st

from dcpy.configuration import PUBLISHING_BUCKET
from dcpy.lifecycle.stores.models import ProductKey
from dcpy.utils import s3
from shared.utils.publishing import read_csv_cached

REVIEW_FOLDER = "review"


def read_review_csv(product_key: ProductKey, name: str) -> pd.DataFrame | None:
    """A csv from the build's review folder, or None for versions that don't have it."""
    path = f"{REVIEW_FOLDER}/{name}.csv"
    if not s3.object_exists(PUBLISHING_BUCKET, f"{product_key.path}/{path}"):
        return None
    return read_csv_cached(product_key, path)


def no_review_file(name: str):
    st.info(
        f"This version has no `{REVIEW_FOLDER}/{name}.csv`. "
        "Published versions and builds before 26adopt don't have review files."
    )


def review_files(product_key: ProductKey):
    st.header("Review Files")
    objects = s3.list_objects(PUBLISHING_BUCKET, f"{product_key.path}/{REVIEW_FOLDER}/")
    if not objects:
        st.write(f"This version has no `{REVIEW_FOLDER}/` folder.")
        return
    st.markdown(
        f"Everything in the build's `{REVIEW_FOLDER}/` folder, for a closer look than this page gives. "
        "`cpdb_mapping_review.gpkg` has every project's geometry candidates, for QGIS or ArcGIS."
    )
    st.dataframe(
        pd.DataFrame(
            {
                "file": [o["Key"].rsplit("/", 1)[-1] for o in objects],
                "size_mb": [round(o["Size"] / 1e6, 1) for o in objects],
            }
        ),
        hide_index=True,
    )

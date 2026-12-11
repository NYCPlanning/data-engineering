import json
import os

import pandas as pd
import sqlalchemy
import streamlit as st

from dcpy.lifecycle.stores.models import ProductKey
from dcpy.utils import postgres
from shared.utils.publishing import get_zip_cached

# Where `dcpy lifecycle builds export` puts the zipped dbt target/ directory
DBT_ZIP = "diagnostics/dbt.zip"

# Enough to see what's wrong without pulling a whole table when a test fails badly
MAX_FAILING_ROWS = 1000

# A rebuild reuses its build's name, so results cached by name have to expire
CACHE_TTL_SECONDS = 600


@st.cache_data(show_spinner=False, ttl=CACHE_TTL_SECONDS)
def read_dbt_test_results(product_key: ProductKey) -> tuple[pd.DataFrame, str] | None:
    """A build's dbt test results and when dbt wrote them, or None when the build has
    no dbt.zip."""
    try:
        zf = get_zip_cached(product_key, DBT_ZIP)
    except FileNotFoundError:
        return None
    run_results = json.loads(zf.read("run_results.json"))
    nodes = json.loads(zf.read("manifest.json"))["nodes"]
    tests = pd.DataFrame(
        [
            {
                # unique_id is test.<project>.<test name>.<hash>
                "test": r["unique_id"].split(".")[2],
                "description": nodes[r["unique_id"]]["description"],
                "status": r["status"],
                "failures": r["failures"],
                "message": r["message"],
                # the store_failures table, "<database>"."<schema>"."<table>"
                "relation_name": r.get("relation_name"),
            }
            for r in run_results["results"]
            if r["unique_id"].startswith("test.")
        ],
        columns=[
            "test",
            "description",
            "status",
            "failures",
            "message",
            "relation_name",
        ],
    )
    return tests, run_results["metadata"]["generated_at"]


@st.cache_data(show_spinner=False, ttl=CACHE_TTL_SECONDS)
def read_failing_rows(relation_name: str, server: str) -> pd.DataFrame:
    database, schema, table = relation_name.strip('"').split('"."')
    # A plain engine rather than PostgresClient, which creates its schema if it's missing
    engine = sqlalchemy.create_engine(
        postgres.generate_engine_uri(server, database),
        # each failing test connects, so an unreachable server would stall the page per test
        connect_args={"connect_timeout": 5},
    )
    with engine.connect() as conn:
        return pd.read_sql(
            sqlalchemy.text(
                f'SELECT * FROM "{schema}"."{table}" LIMIT {MAX_FAILING_ROWS}'
            ),
            conn,
        )


def failing_rows(test: pd.Series, server: str | None) -> None:
    if not test["relation_name"]:
        st.info("This test didn't store its failing rows.")
        return
    if not server:
        return
    try:
        rows = read_failing_rows(test["relation_name"], server)
    # A dropped build schema raises the first, a bad connection the second, and a
    # malformed server URL the third.
    except (pd.errors.DatabaseError, sqlalchemy.exc.SQLAlchemyError, ValueError) as e:
        st.warning(f"Couldn't read `{test['relation_name']}`: {e}")
        return
    # The build schema holds whatever ran there last, which may not be this build
    if len(rows) < MAX_FAILING_ROWS and len(rows) != test["failures"]:
        st.warning(
            f"The build database has {len(rows)} rows for this test, but this build "
            f"had {test['failures']}. A later build has probably replaced them."
        )
    st.dataframe(rows, hide_index=True)


def dbt_tests_report(product_key: ProductKey) -> None:
    st.header("dbt tests")
    results = read_dbt_test_results(product_key)
    if results is None:
        st.info(f"This build has no `{DBT_ZIP}`, so there are no dbt test results.")
        return
    tests, generated_at = results
    st.caption(f"From the build's `run_results.json`, written {generated_at}")

    flagged = tests[tests["status"] != "pass"]
    if flagged.empty:
        st.success(f"All {len(tests)} tests passed.")
    else:
        st.markdown(
            f"{len(flagged)} of {len(tests)} tests didn't pass. "
            f"Failing rows come from the build database, up to {MAX_FAILING_ROWS} per test."
        )
        server = os.environ.get("BUILD_ENGINE_SERVER")
        if not server:
            st.warning(
                "`BUILD_ENGINE_SERVER` isn't set, so failing rows can't be read."
            )
        for _, test in flagged.iterrows():
            label = test["description"] or f"`{test['test']}`"
            with st.expander(f"{label} ({test['status']}, {test['failures']} rows)"):
                st.caption(f"`{test['test']}`")
                failing_rows(test, server)
    with st.expander("All tests"):
        st.dataframe(tests.drop(columns="relation_name"), hide_index=True)

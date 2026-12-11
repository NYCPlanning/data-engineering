import pytest
from streamlit.testing.v1 import AppTest


def page_with_dbt_tests():
    """The dbt tests section for one failing test, then a header standing in for the
    rest of the page."""
    import pandas as pd
    import streamlit as st

    from shared.components import dbt_tests

    failing_test = {
        "test": "not_null_model_column",
        "description": "Every row has a column.",
        "status": "warn",
        "failures": 2,
        "message": "Got 2 results",
        "relation_name": '"db"."build__tests"."not_null_model_column"',
    }
    dbt_tests.read_dbt_test_results = lambda key: (pd.DataFrame([failing_test]), "")
    dbt_tests.dbt_tests_report(None)
    st.header("rest of the page")


@pytest.mark.parametrize(
    "build_engine_server",
    # nothing listens on port 1, so the connection is refused right away
    [
        "postgresql://user:password@127.0.0.1:1",
        "postgresql://user:password@127.0.0.1:",
        None,
    ],
    ids=["unreachable", "malformed", "unset"],
)
def test_dbt_tests_without_a_database_dont_stop_the_page(
    monkeypatch, build_engine_server
):
    if build_engine_server:
        monkeypatch.setenv("BUILD_ENGINE_SERVER", build_engine_server)
    else:
        monkeypatch.delenv("BUILD_ENGINE_SERVER", raising=False)

    page = AppTest.from_function(page_with_dbt_tests, default_timeout=30).run()

    assert not page.exception
    assert len(page.warning) == 1
    assert "rest of the page" in [header.value for header in page.header]

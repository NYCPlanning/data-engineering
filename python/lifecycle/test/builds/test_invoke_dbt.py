from unittest.mock import MagicMock, patch

import pytest

from dcpy.lifecycle.builds.dbt import invoke_dbt


def _result(success=True, exception=None):
    r = MagicMock()
    r.success = success
    r.exception = exception
    r.result = None
    return r


@patch("dbt.cli.main.dbtRunner")
def test_invoke_dbt_passes_args(runner):
    runner.return_value.invoke.return_value = _result()
    invoke_dbt(["build", "--select", "staging"])
    runner.return_value.invoke.assert_called_once_with(["build", "--select", "staging"])


@patch("dbt.cli.main.dbtRunner")
def test_invoke_dbt_raises_on_failed_node(runner):
    runner.return_value.invoke.return_value = _result(success=False)
    with pytest.raises(RuntimeError, match="handled error"):
        invoke_dbt(["test"])


@patch("dbt.cli.main.dbtRunner")
def test_invoke_dbt_raises_on_exception(runner):
    runner.return_value.invoke.return_value = _result(
        success=False, exception=ValueError("boom")
    )
    with pytest.raises(RuntimeError, match="boom"):
        invoke_dbt(["seed"])

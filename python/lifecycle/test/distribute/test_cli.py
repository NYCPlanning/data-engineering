from pathlib import Path

import pytest
from typer.testing import CliRunner

from dcpy.lifecycle.distribute import _cli
from dcpy.lifecycle.models import DistributeResult

runner = CliRunner()
ARGS = ["colp", "colp", "24c", "some/package", "socrata"]


def _result(success: bool) -> DistributeResult:
    return DistributeResult(
        product="colp",
        dataset="colp",
        version="24c",
        destination_id="socrata",
        local_package_path=Path("some/package"),
        success=success,
        result_summary="Distribution succeeded" if success else "Distribution Failed",
        result_details="all good" if success else "404 Client Error",
    )


@pytest.mark.parametrize("success, exit_code", [(True, 0), (False, 1)])
def test_from_local_prints_result_and_exits(monkeypatch, success, exit_code):
    calls = []

    def fake(**kwargs):
        calls.append(kwargs)
        return _result(success)

    monkeypatch.setattr(_cli.distribute, "to_dataset_destination", fake)
    result = runner.invoke(_cli.app, ["from_local", *ARGS])

    assert result.exit_code == exit_code, result.output
    assert calls[0]["destination_id"] == "socrata"
    assert ("all good" if success else "404 Client Error") in result.output

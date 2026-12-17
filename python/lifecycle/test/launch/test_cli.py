"""The CLIs build a launch request and hand it on, so their validation is the model's."""

from unittest import mock

import pytest
from typer.testing import CliRunner

from dcpy.lifecycle.distribute import _cli as distribute_cli
from dcpy.lifecycle.distribute import requests as distribute_requests
from dcpy.lifecycle.launch import (
    DistributeRequest,
    IngestRequest,
    PackageRequest,
    PublishRequest,
)
from dcpy.lifecycle.package import _cli as package_cli
from dcpy.lifecycle.package import dataset_packages
from dcpy.lifecycle.scripts import ingest as ingest_script
from dcpy.lifecycle.stores import publishing

runner = CliRunner()


def _app(fn):
    import typer

    app = typer.Typer()
    app.command()(fn)
    return app


def test_ingest_cli_builds_request():
    with mock.patch.object(ingest_script, "run_request") as run_request:
        result = runner.invoke(
            _app(ingest_script.run), ["dcp_mappluto", "-v", "25v1", "-s"]
        )
    assert result.exit_code == 0, result.output
    run_request.assert_called_once_with(
        IngestRequest(template="dcp_mappluto", version="25v1", push=True)
    )


def test_ingest_cli_overwrite_without_version_fails():
    with mock.patch.object(ingest_script, "ingest") as ingest:
        result = runner.invoke(_app(ingest_script.run), ["dcp_mappluto", "--overwrite"])
    assert result.exit_code != 0
    assert "overwrite requires an explicit version" in str(result.exception)
    ingest.assert_not_called()


@pytest.mark.parametrize(
    "app, args",
    [
        (_app(ingest_script.run), ["dcp_mappluto", "-v", "25v1", "--latest"]),
        (publishing.app, ["publish", "-p", "template", "-v", "2025", "--latest"]),
    ],
)
def test_latest_option_is_gone(app, args):
    """No pointer folders: ingest and publish have no --latest."""
    result = runner.invoke(app, args)
    assert result.exit_code != 0
    assert "No such option" in result.output


def test_publish_cli_builds_request():
    with mock.patch.object(publishing, "publish_request") as publish_request:
        result = runner.invoke(
            publishing.app,
            ["publish", "-p", "template", "-v", "2025"],
        )
    assert result.exit_code == 0, result.output
    publish_request.assert_called_once_with(
        PublishRequest(product="template", version="2025"), download_metadata=False
    )


def test_publish_cli_keeps_download_metadata():
    """Not part of the request, but the CLI still takes it."""
    with mock.patch.object(publishing, "publish_request") as publish_request:
        result = runner.invoke(
            publishing.app,
            ["publish", "-p", "template", "-v", "2025", "--download-metadata"],
        )
    assert result.exit_code == 0, result.output
    publish_request.assert_called_once_with(
        PublishRequest(product="template", version="2025"), download_metadata=True
    )


def test_distribute_cli_builds_request():
    with mock.patch.object(
        distribute_requests, "run_request", return_value=[]
    ) as run_request:
        result = runner.invoke(
            distribute_cli.app,
            ["product", "pluto", "--version", "25v1", "-i", "socrata", "--dry-run"],
        )
    assert result.exit_code == 0, result.output
    run_request.assert_called_once_with(
        DistributeRequest(
            product="pluto", version="25v1", destination_ids=["socrata"], dry_run=True
        )
    )


def test_package_cli_builds_request():
    with mock.patch.object(
        dataset_packages, "run_request", return_value=[]
    ) as run_request:
        result = runner.invoke(
            package_cli.app,
            ["datasets", "pluto", "bytes", "--version", "25v1", "-d", "pluto"],
        )
    assert result.exit_code == 0, result.output
    run_request.assert_called_once_with(
        PackageRequest(
            product="pluto", source="bytes", version="25v1", datasets=["pluto"]
        )
    )


def test_plan_cli_builds_request(tmp_path):
    from dcpy.lifecycle.builds import plan

    recipe = tmp_path / "template" / "recipe-minor.yml"
    with (
        mock.patch.object(plan, "plan") as plan_fn,
        mock.patch.object(plan, "BuildRequest", wraps=plan.BuildRequest) as request,
    ):
        result = runner.invoke(
            plan.app,
            ["recipe", "-r", str(recipe), "-v", "2025"],
            catch_exceptions=False,
        )
    assert result.exit_code == 0, result.output
    request.assert_called_once_with(
        product="template", version="2025", recipe_file="recipe-minor", config={}
    )
    plan_fn.assert_called_once_with(
        recipe, "2025", output_path=None, config_overrides={}
    )


def test_plan_cli_parses_config(tmp_path):
    from dcpy.lifecycle.builds import plan

    recipe = tmp_path / "template" / "recipe.yml"
    recipe.parent.mkdir()
    recipe.write_text(
        """
name: t
product: template
inputs: {datasets: []}
config:
  fix: {type: bool, default: false, description: Fix it}
  n: {type: int, default: 1, description: How many}
"""
    )
    with mock.patch.object(plan, "plan") as plan_fn:
        result = runner.invoke(
            plan.app,
            ["recipe", "-r", str(recipe), "--config", "fix=true", "-c", "n=3"],
            catch_exceptions=False,
        )
    assert result.exit_code == 0, result.output
    plan_fn.assert_called_once_with(
        recipe, None, output_path=None, config_overrides={"fix": True, "n": 3}
    )

    with mock.patch.object(plan, "plan"):
        result = runner.invoke(plan.app, ["recipe", "-r", str(recipe), "-c", "n=x"])
    assert result.exit_code != 0
    assert "isn't an int" in str(result.exception)


def test_plan_request_recipe_path(tmp_path):
    from dcpy.lifecycle.builds.plan import request_recipe_path
    from dcpy.lifecycle.launch import BuildRequest

    request = BuildRequest(product="pluto", recipe_file="recipe-minor")
    assert (
        request_recipe_path(request, tmp_path)
        == tmp_path / "pluto" / "recipe-minor.yml"
    )

"""The build job's two branches: a request with `from_build` starts the build from that build's
folder (run.from_build), and plan, load and transform are skipped; one without it plans, and
from_build is skipped. Either way the same package, qa and upload ops run on the build, and
upload reports it as a partition of `<product>/builds`, a build from a build with the build
it's from."""

from types import SimpleNamespace

import pytest
from builds.jobs import build_job, run_config
from dagster import DagsterInstance

from dcpy.lifecycle.builds import run
from dcpy.lifecycle.builds.artifacts import builds as build_artifacts
from dcpy.lifecycle.launch import BuildRequest

PRODUCT = "cscl"  # not on Postgres: no build database to look up
SOURCE = "20261201T0900-26v1"
NEW = "20261223T1200-26v1"
PLANNED = "20261223T1200-26v2"


@pytest.fixture
def calls(monkeypatch, tmp_path):
    seen: dict = {"package_path": tmp_path / "package"}

    def planned(build_id: str, version: str, from_build: str | None = None):
        folder = tmp_path / build_id
        folder.mkdir(exist_ok=True)
        lock = folder / "recipe.lock.yml"
        lock.write_text(
            f"name: t\nproduct: {PRODUCT}\nversion: {version}\ninputs: {{}}\n"
        )
        return run.PlannedBuild(
            product=PRODUCT,
            build_id=build_id,
            version=version,
            lock_path=str(lock),
            product_path=str(tmp_path / PRODUCT),
            from_build=from_build,
        )

    def record(name, result=None):
        def call(build, *args):
            seen[name] = (build, *args)
            return result

        return call

    def transform(build):
        seen["transform"] = (build,)
        return build.build_dir

    def from_build(request: BuildRequest, **_):
        seen["from_build"] = request
        return planned(NEW, request.version or "", from_build=request.from_build)

    def plan(request: BuildRequest, **_):
        seen["plan"] = request
        return planned(PLANNED, "26v2")

    monkeypatch.setattr(run, "plan", plan)
    monkeypatch.setattr(run, "from_build", from_build)
    monkeypatch.setattr(run, "load", record("load", SimpleNamespace(datasets=[])))
    monkeypatch.setattr(run, "transform", transform)
    monkeypatch.setattr(run, "package", record("package", tmp_path / "package"))
    monkeypatch.setattr(run, "qa", record("qa", None))
    monkeypatch.setattr(run, "upload", record("upload", {"build": "", "package": ""}))
    monkeypatch.setattr(
        build_artifacts,
        "get_build_metadata",
        lambda product, build_id: SimpleNamespace(dbt_nodes=[]),
    )
    monkeypatch.setattr(
        build_artifacts, "build_path", lambda product, build_id: f"{product}/{build_id}"
    )
    return seen


def _execute(request: BuildRequest):
    return build_job.execute_in_process(
        run_config=run_config("build", request),
        instance=DagsterInstance.ephemeral(),
    )


def _steps(result, event: str) -> set[str]:
    return {e.step_key for e in result.all_events if e.event_type_value == event}


def _reported(result) -> list:
    return [
        e.event_specific_data.materialization
        for e in result.all_events
        if e.event_type_value == "ASSET_MATERIALIZATION"
    ]


def test_from_build_skips_plan_load_and_transform(calls):
    result = _execute(BuildRequest(product=PRODUCT, from_build=SOURCE))
    assert result.success
    assert _steps(result, "STEP_SKIPPED") == {"plan", "load", "transform"}
    assert _steps(result, "STEP_SUCCESS") == {
        "build_request",
        "from_build",
        "package",
        "qa",
        "upload",
    }
    assert {"plan", "load", "transform"}.isdisjoint(calls)
    assert calls["from_build"].from_build == SOURCE
    assert calls["from_build"].version == "26v1"

    # package, qa and upload get the new build, its output the folder from_build made
    package_build = calls["package"][0]
    assert (package_build.build_id, package_build.from_build) == (NEW, SOURCE)
    assert calls["qa"][0] == package_build
    # each given the folder from_build made, explicitly
    assert calls["package"][1] == calls["qa"][1] == package_build.build_dir
    uploaded, output, package, qa = calls["upload"]
    assert uploaded == package_build
    assert output == package_build.build_dir
    assert package == calls["package_path"]
    assert qa is None

    [reported] = _reported(result)
    assert reported.partition == NEW
    assert reported.asset_key.path == [PRODUCT, "builds"]
    assert reported.metadata["from_build"].value == SOURCE


def test_a_plain_request_skips_from_build(calls):
    result = _execute(BuildRequest(product=PRODUCT))
    assert result.success
    assert _steps(result, "STEP_SKIPPED") == {"from_build"}
    assert "from_build" not in calls
    assert calls["package"][0].build_id == PLANNED
    assert calls["upload"][1] == calls["transform"][0].build_dir
    [reported] = _reported(result)
    assert reported.partition == PLANNED
    assert "from_build" not in reported.metadata

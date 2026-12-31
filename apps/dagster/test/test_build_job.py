"""The build job: one op per stage, each one dcpy.lifecycle.builds.run call, passing the receipts
the stages return (each naming the location its stage wrote). A request with `from_build` takes
the from_build branch, and plan, load and transform are skipped; one without it plans, and
from_build is skipped. Either way the same package and qa ops follow, and qa reports the build
as a partition of `<product>/builds` from the receipts."""

from datetime import datetime

import pytest
from builds.jobs import build_job, run_config
from builds.sensors import PACKAGING_JOBS
from dagster import DagsterInstance

from dcpy.lifecycle.builds import run
from dcpy.lifecycle.builds.models import (
    BuildMetadata,
    DbtNodeResult,
    LoadResult,
    Recipe,
)
from dcpy.lifecycle.launch import BuildRequest
from dcpy.lifecycle.stores import locations

PRODUCT = "cscl"
SOURCE = "20261201T0900-26v1"
NEW = "20261223T1200-26v1"
PLANNED = "20261223T1200-26v2"
BUILDS = "edm.publishing.builds"


def _at(build_id: str, stage) -> locations.Location:
    return locations.location(BUILDS, PRODUCT, build_id, stage)


def _metadata(
    build_id: str, version: str, from_build: str | None = None, review: bool = True
):
    recipe = Recipe.model_validate(
        {
            "name": "t",
            "product": PRODUCT,
            "version": version,
            "build_name": build_id,
            "inputs": {},
            "publish": {"review": review},
        }
    )
    return BuildMetadata(
        timestamp=datetime(2026, 12, 23),
        recipe=recipe,
        from_build=from_build,
        dbt_nodes=[
            DbtNodeResult(unique_id="model.a", status="success", seconds=1.5),
            DbtNodeResult(unique_id="test.b", status="fail", seconds=0.5),
        ],
    )


@pytest.fixture
def calls(monkeypatch):
    """Each stage's arguments, by stage. The stages return receipts as lifecycle would."""
    seen: dict = {}

    def plan(request: BuildRequest, **_):
        seen["plan"] = request
        return run.Planned(
            location=_at(PLANNED, "plan"),
            version="26v2",
            schema_name="cscl_x",
            config={"fix": True},
        )

    def load(plan, **_):
        seen["load"] = plan
        return run.Loaded(
            plan=plan,
            engine="duckdb",
            schema_name="cscl_x",
            result=LoadResult(name="t", build_name=PLANNED, datasets={}),
        )

    def transform(plan, loaded, **_):
        seen["transform"] = (plan, loaded)
        return run.Built(
            location=_at(PLANNED, "build"),
            plan=plan,
            metadata=_metadata(PLANNED, "26v2"),
        )

    def from_build(request: BuildRequest, **_):
        seen["from_build"] = request
        return run.Built(
            location=_at(NEW, "build"),
            plan=_at(NEW, "plan"),
            metadata=_metadata(NEW, "26v1", from_build=request.from_build),
        )

    def package(build, **_):
        seen["package"] = build
        out = locations.location(BUILDS, PRODUCT, build.build_id, "package")
        return run.Packaged(
            location=out, build=build, datasets={"lion": out.at("lion")}
        )

    def qa(build, package, **_):
        seen["qa"] = (build, package)
        out = locations.empty(locations.location(BUILDS, PRODUCT, build.build_id, "qa"))
        return run.QAed(location=out, build=build, package=package, note="no QA stage")

    for name, fake in {
        "plan": plan,
        "load": load,
        "transform": transform,
        "from_build": from_build,
        "package": package,
        "qa": qa,
    }.items():
        monkeypatch.setattr(run, name, fake)
    return seen


def _execute(request: BuildRequest, instance: DagsterInstance | None = None):
    return build_job.execute_in_process(
        run_config=run_config("build", request),
        instance=instance or DagsterInstance.ephemeral(),
    )


def _steps(result, event: str) -> set[str]:
    return {e.step_key for e in result.all_events if e.event_type_value == event}


def _reported(result) -> list:
    return [
        e.event_specific_data.materialization
        for e in result.all_events
        if e.event_type_value == "ASSET_MATERIALIZATION"
    ]


def test_a_build_passes_each_stage_the_location_it_reads(calls):
    instance = DagsterInstance.ephemeral()
    result = _execute(BuildRequest(product=PRODUCT), instance)
    assert result.success
    assert _steps(result, "STEP_SKIPPED") == {"from_build", "publish_build"}
    assert _steps(result, "STEP_SUCCESS") == {
        "build_request",
        "plan",
        "load",
        "transform",
        "package",
        "qa",
    }
    assert "from_build" not in calls
    assert calls["load"] == _at(PLANNED, "plan")
    plan, loaded = calls["transform"]
    assert plan == loaded.plan == _at(PLANNED, "plan")
    assert calls["package"] == _at(PLANNED, "build")
    assert calls["qa"] == (_at(PLANNED, "build"), _at(PLANNED, "package"))
    # a run with non-default config is tagged
    run_record = instance.get_run_by_id(result.run_id)
    assert run_record and run_record.tags.get("config") == "custom"

    [reported] = _reported(result)
    assert reported.asset_key.path == [PRODUCT, "builds"]
    assert reported.partition == PLANNED
    md = {k: v.value for k, v in reported.metadata.items()}
    assert md["version"] == "26v2"
    # qa was empty: not a stage the build has
    assert md["stages"] == ["build", "package", "plan"]
    assert md["path"] == _at(PLANNED, "build").key
    assert md["dbt_nodes"] == 2
    assert md["dbt_failed"] == ["test.b"]
    assert md["dbt_seconds"] == 2.0
    assert "from_build" not in md


def test_from_build_skips_plan_load_and_transform(calls):
    result = _execute(BuildRequest(product=PRODUCT, from_build=SOURCE))
    assert result.success
    assert _steps(result, "STEP_SKIPPED") == {
        "plan",
        "load",
        "transform",
        "publish_build",
    }
    assert _steps(result, "STEP_SUCCESS") == {
        "build_request",
        "from_build",
        "package",
        "qa",
    }
    assert {"plan", "load", "transform"}.isdisjoint(calls)
    assert calls["from_build"].from_build == SOURCE
    assert calls["from_build"].version == "26v1"
    # package and qa get the new build's output
    assert calls["package"] == _at(NEW, "build")
    assert calls["qa"] == (_at(NEW, "build"), _at(NEW, "package"))

    [reported] = _reported(result)
    assert reported.partition == NEW
    assert reported.metadata["from_build"].value == SOURCE


def test_a_failed_stage_fails_the_run_unreported(calls, monkeypatch):
    def failing(*_, **__):
        raise ValueError("cscl's profiles.yml targets Postgres")

    monkeypatch.setattr(run, "plan", failing)
    result = build_job.execute_in_process(
        run_config=run_config("build", BuildRequest(product=PRODUCT)),
        instance=DagsterInstance.ephemeral(),
        raise_on_error=False,
    )
    assert not result.success
    [failure] = [e for e in result.all_events if e.event_type_value == "STEP_FAILURE"]
    assert failure.step_key == "plan"
    assert "profiles.yml" in failure.event_specific_data.error.to_string()
    assert not _reported(result)


def test_an_unreviewed_build_is_published_after_qa(calls, monkeypatch):
    """A recipe with `publish: {review: false}`: publish_build runs after qa, publishing the
    build (its next patch when the version is published), and reports it with its packages."""
    from dcpy.lifecycle.builds.artifacts import published
    from dcpy.lifecycle.stores import packages
    from dcpy.lifecycle.stores.models import PublishKey

    def transform(plan, loaded, **_):
        return run.Built(
            location=_at(PLANNED, "build"),
            plan=plan,
            metadata=_metadata(PLANNED, "26v2", review=False),
        )

    publishing = []

    def publish_build(build, *, is_patch=False):
        publishing.append((build, is_patch))
        return PublishKey(PRODUCT, "26v2")

    monkeypatch.setattr(run, "transform", transform)
    monkeypatch.setattr(run, "publish_build", publish_build)
    monkeypatch.setattr(
        published,
        "get_metadata",
        lambda product, version: _metadata(PLANNED, "26v2", review=False),
    )
    monkeypatch.setattr(
        packages, "published_packages", lambda product, version: {"lion": "lion/"}
    )
    result = _execute(BuildRequest(product=PRODUCT))
    assert result.success
    assert "publish_build" in _steps(result, "STEP_SUCCESS")
    assert publishing == [(_at(PLANNED, "build"), True)]
    assert [(m.asset_key.path, m.partition) for m in _reported(result)] == [
        ([PRODUCT, "builds"], PLANNED),
        ([PRODUCT, "published"], "26v2"),
        ([PRODUCT, "lion.package"], "26v2"),
    ]
    # auto_distribute reads build runs too
    assert build_job.name in PACKAGING_JOBS

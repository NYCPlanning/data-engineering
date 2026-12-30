"""The ingest job: the request op, then one op per stage, each one dcpy.lifecycle.ingest.run
call, passing the receipts the stages return. transform reports what it archived, from its
receipt, as partitions of the dataset assets; a version archived already reports nothing."""

import pytest
from dagster import AssetKey, DagsterInstance
from ingest_fakes import DATASETS, RAW, TIMESTAMP, Stages

from dcpy.lifecycle import config as lifecycle_config
from dcpy.lifecycle import connectivity, run_dirs
from dcpy.lifecycle.ingest import locations
from dcpy.lifecycle.launch import IngestRequest
from ingest import assets
from ingest.job import ingest_job, run_config

TEMPLATE = "libraries"
REQUEST = IngestRequest(template=TEMPLATE, version="v1", push=True)


@pytest.fixture(autouse=True)
def templates(tmp_path, monkeypatch):
    defs = tmp_path / "templates"
    defs.mkdir()
    (defs / f"{TEMPLATE}.yml").write_text(f"id: {TEMPLATE}\n")
    monkeypatch.setattr(connectivity, "template_directory", lambda: defs)
    assets.dependency_graph.cache_clear()
    yield
    assets.dependency_graph.cache_clear()


def _run(instance: DagsterInstance, request: IngestRequest = REQUEST):
    result = ingest_job.execute_in_process(
        run_config=run_config(request), instance=instance
    )
    assert result.success
    return result


def _materializations(instance: DagsterInstance) -> list:
    return [
        e.asset_materialization
        for e in instance.get_latest_materialization_events(
            [AssetKey(["ingest", TEMPLATE])]
        ).values()
        if e and e.asset_materialization
    ]


def test_run_config_names_the_request_op():
    assert run_config(REQUEST) == {
        "ops": {"run_ingest": {"config": {"request": REQUEST.model_dump()}}}
    }


def test_each_stage_is_handed_the_receipts_before_it(monkeypatch):
    stages = Stages().install(monkeypatch)
    result = _run(DagsterInstance.ephemeral())

    assert [e.step_key for e in result.get_step_success_events()] == [
        "run_ingest",
        "ingest_plan",
        "ingest_extract",
        "ingest_transform",
    ]
    (request,) = stages.calls["plan"]
    assert request == REQUEST
    (planned,) = stages.calls["extract"]
    assert planned.request == REQUEST
    planned_again, extracted = stages.calls["transform"]
    assert planned_again == planned
    assert extracted.location == locations.archive(RAW, TEMPLATE, TIMESTAMP)


def test_transform_reports_what_it_archived(monkeypatch):
    Stages().install(monkeypatch)
    instance = DagsterInstance.ephemeral()
    result = _run(instance)

    assert instance.get_dynamic_partitions(f"ingest__{TEMPLATE}") == ["v1"]
    [materialization] = result.asset_materializations_for_node("ingest_transform")
    assert materialization.partition == "v1"
    assert {k: v.value for k, v in materialization.metadata.items()} == {
        "version": "v1",
        "template": TEMPLATE,
        "store": DATASETS,
        "run_id": result.run_id,
    }


def test_archived_already_reports_nothing(monkeypatch):
    stages = Stages(already_archived=True).install(monkeypatch)
    instance = DagsterInstance.ephemeral()
    _run(instance)

    planned, extracted = stages.calls["transform"]
    assert planned.already_archived and extracted.location.empty
    assert instance.get_dynamic_partitions(f"ingest__{TEMPLATE}") == []
    assert _materializations(instance) == []


def test_stages_run_in_the_runs_data_dir(tmp_path, monkeypatch):
    """Each op points lifecycle at the run's data dir; lifecycle stages its work there."""
    monkeypatch.setenv(run_dirs.RUNS_DIR_ENV, str(tmp_path / "runs"))
    monkeypatch.setenv(lifecycle_config.DATA_DIR_ENV, str(tmp_path / "data"))
    monkeypatch.setenv(lifecycle_config.CACHE_DIR_ENV, str(tmp_path / "cache"))
    monkeypatch.setitem(
        lifecycle_config.CONF, "local_data_path", str(tmp_path / "data")
    )
    stages = Stages().install(monkeypatch)
    seen: list[str] = []
    plan = stages.plan

    def recording_plan(request, **kwargs):
        seen.append(lifecycle_config.CONF["local_data_path"])
        return plan(request, **kwargs)

    monkeypatch.setattr("dcpy.lifecycle.ingest.run.plan", recording_plan)
    result = _run(DagsterInstance.ephemeral())
    assert seen == [str(tmp_path / "runs" / result.run_id)]

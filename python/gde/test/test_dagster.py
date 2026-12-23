"""DCP's run backend, the Dagster GraphQL client (dcpy.gde.dagster), against a fake GraphQL
endpoint that keeps runs in memory; and that dcpy.gde.setup() registers it."""

import re
import uuid
from unittest import mock

import pytest

from dcpy.gde import dagster
from dcpy.lifecycle import launch
from dcpy.lifecycle.launch import LaunchError, RunStatus

URL = "http://dagster.test"


class FakeDagster:
    """Answers the client's operations the way Dagster's GraphQL API does."""

    def __init__(self):
        self.runs: list[dict] = []  # newest last
        self.launches: list[dict] = []
        self.calls: list[tuple[str, dict]] = []

    def __call__(self, url: str, query: str, variables: dict) -> dict:
        assert url == URL
        match = re.search(r"\b(launchRun|runsOrError|runOrError|terminateRun)\b", query)
        assert match
        op = match[1]
        self.calls.append((op, variables))
        if op == "runsOrError":
            # Every listing carries the step stats: a table is one query.
            assert "stepStats" in query
        return {op: getattr(self, f"_{op}")(variables)}

    def _launchRun(self, variables: dict) -> dict:
        params = variables["params"]
        self.launches.append(params)
        run = {
            "runId": str(uuid.uuid4()),
            "jobName": params["selector"]["jobName"],
            "status": "QUEUED",
            "creationTime": 1.0,
            "startTime": None,
            "endTime": None,
            "tags": params["executionMetadata"]["tags"],
            "stepStats": [],
        }
        self.runs.append(run)
        return {"__typename": "LaunchRunSuccess", "run": run}

    def _runsOrError(self, variables: dict) -> dict:
        f = variables["filter"]
        tags = {t["key"]: t["value"] for t in f.get("tags", [])}
        found = [
            r
            for r in reversed(self.runs)
            if tags.items() <= {t["key"]: t["value"] for t in r["tags"]}.items()
            and r["jobName"] == f.get("pipelineName", r["jobName"])
            and r["status"] in f.get("statuses", [r["status"]])
        ]
        return {"__typename": "Runs", "results": found[: variables["limit"]]}

    def _runOrError(self, variables: dict) -> dict:
        for r in self.runs:
            if r["runId"] == variables["runId"]:
                return {"__typename": "Run", **r}
        return {"__typename": "RunNotFoundError", "message": "not found"}

    def _terminateRun(self, variables: dict) -> dict:
        for r in self.runs:
            if r["runId"] == variables["runId"]:
                r["status"] = "CANCELED"
        return {"__typename": "TerminateRunSuccess"}


@pytest.fixture
def fake() -> FakeDagster:
    return FakeDagster()


@pytest.fixture
def client(fake) -> dagster.DagsterClient:
    return dagster.DagsterClient(URL, public_url="https://dag.example", transport=fake)


def _step(key, status, start, end=None):
    return {"stepKey": key, "status": status, "startTime": start, "endTime": end}


def test_setup_registers_it(monkeypatch):
    monkeypatch.setenv("DAGSTER_URL", URL)
    backend = launch.get_backend()
    assert isinstance(backend, dagster.DagsterClient)
    assert backend.url == URL


def test_registering_it_needs_no_url(monkeypatch):
    """setup reads no Dagster env: only a lookup does, and says what's missing."""
    monkeypatch.delenv("DAGSTER_URL", raising=False)
    with pytest.raises(LaunchError, match="DAGSTER_URL"):
        launch.get_backend()


def test_launch_sends_the_request_in_the_first_ops_config(client, fake):
    run = launch.launch("build", {"product": "template"}, client)
    assert not run.existing
    assert run.status == RunStatus.queued
    assert run.url == f"https://dag.example/runs/{run.run_id}"
    (params,) = fake.launches
    assert params["selector"] == {
        "repositoryLocationName": dagster.LOCATION,
        "repositoryName": dagster.REPOSITORY,
        "jobName": "build",
    }
    assert params["runConfigData"] == {
        "ops": {
            "build_request": {
                "config": {
                    "request": {
                        "product": "template",
                        "version": None,
                        "recipe_file": "recipe",
                        "config": {},
                        "git_ref": None,
                        "from_build": None,
                    }
                }
            }
        }
    }
    tags = {t["key"]: t["value"] for t in params["executionMetadata"]["tags"]}
    assert tags == {
        "request_hash": launch.request_hash("build", {"product": "template"}),
        "product": "template",
    }


def test_every_job_has_an_op():
    assert set(dagster.JOB_OPS) == set(launch.REQUESTS)
    with pytest.raises(LaunchError, match="No Dagster job"):
        dagster.run_config("grid", {})


def test_identical_launch_returns_the_run_in_flight(client, fake):
    first = launch.launch("build", {"product": "template"}, client)
    again = launch.launch("build", {"product": "template"}, client)
    assert again.run_id == first.run_id and again.existing
    assert len(fake.launches) == 1


@pytest.mark.parametrize("status", ["SUCCESS", "FAILURE", "CANCELED", "CANCELING"])
def test_finished_run_isnt_active(client, fake, status):
    first = launch.launch("build", {"product": "template"}, client)
    fake.runs[0]["status"] = status
    assert launch.active_run("build", {"product": "template"}, client) is None
    again = launch.launch("build", {"product": "template"}, client)
    assert again.run_id != first.run_id


@pytest.mark.parametrize(
    "dagster_status, status",
    [
        ("QUEUED", RunStatus.queued),
        ("NOT_STARTED", RunStatus.queued),
        ("STARTING", RunStatus.running),
        ("STARTED", RunStatus.running),
        ("SUCCESS", RunStatus.succeeded),
        ("FAILURE", RunStatus.failed),
        ("CANCELING", RunStatus.canceled),
        ("CANCELED", RunStatus.canceled),
    ],
)
def test_status_mapping(dagster_status, status):
    assert dagster.status(dagster_status) == status


def test_unknown_status_raises():
    with pytest.raises(LaunchError, match="Unknown Dagster run status"):
        dagster.status("WEIRD")


def test_runs_list_newest_first_with_their_current_steps(client, fake):
    a = launch.launch("build", {"product": "template"}, client)
    launch.launch("build", {"product": "pluto"}, client)
    b = launch.launch("publish", {"product": "template", "version": "24Q3"}, client)
    fake.runs[0]["status"] = "STARTED"
    fake.runs[0]["stepStats"] = [
        _step("plan", "SUCCESS", 1, 2),
        _step("load", "IN_PROGRESS", 3),
    ]
    fake.calls.clear()
    found = client.runs(tags={"product": "template"})
    assert [r.run_id for r in found] == [b.run_id, a.run_id]
    assert found[1].status == RunStatus.running
    assert found[1].current_step == "load"
    assert found[0].current_step is None
    assert [op for op, _ in fake.calls] == ["runsOrError"]  # one query


def test_current_step():
    assert dagster.current_step([]) is None
    assert dagster.current_step([_step("plan", "SUCCESS", 1, 2)]) == "plan"
    assert (
        dagster.current_step(
            [_step("plan", "SUCCESS", 1, 2), _step("load", "IN_PROGRESS", 3)]
        )
        == "load"
    )
    # in progress without a status yet
    assert (
        dagster.current_step([_step("plan", "SUCCESS", 1, 2), _step("load", None, 3)])
        == "load"
    )
    # between steps: the last to finish
    assert (
        dagster.current_step(
            [_step("plan", "SUCCESS", 1, 2), _step("load", "SUCCESS", 3, 4)]
        )
        == "load"
    )


def test_run(client, fake):
    launched = launch.launch("build", {"product": "template"}, client)
    assert client.run(launched.run_id).run_id == launched.run_id
    with pytest.raises(LaunchError, match="not found"):
        client.run("nope")


def test_wait_polls_until_finished(client, fake):
    run = launch.launch("build", {"product": "template"}, client)
    statuses = iter(["STARTED", "SUCCESS"])

    def advance(_):
        fake.runs[0]["status"] = next(statuses)

    with mock.patch.object(dagster.time, "sleep", side_effect=advance):
        done = client.wait(run.run_id, poll=0)
    assert done.status == RunStatus.succeeded


def test_terminate(client, fake):
    run = launch.launch("build", {"product": "template"}, client)
    client.terminate(run.run_id)
    assert client.run(run.run_id).status == RunStatus.canceled


def test_launch_failure_raises(client, fake):
    fake._launchRun = lambda _: {
        "__typename": "RunConfigValidationInvalid",
        "errors": [{"message": "bad"}],
    }
    with pytest.raises(LaunchError, match="bad"):
        launch.launch("build", {"product": "template"}, client)


def test_url_from_env(monkeypatch, fake):
    monkeypatch.delenv("DAGSTER_URL", raising=False)
    with pytest.raises(LaunchError, match="DAGSTER_URL"):
        dagster.DagsterClient(transport=fake)
    monkeypatch.setenv("DAGSTER_URL", URL + "/")
    monkeypatch.delenv("DAGSTER_PUBLIC_URL", raising=False)
    c = dagster.DagsterClient(transport=fake)
    assert c.run_url("x") == f"{URL}/runs/x"
    monkeypatch.setenv("DAGSTER_PUBLIC_URL", "https://public.example/")
    assert dagster.DagsterClient(transport=fake).run_url("x") == (
        "https://public.example/runs/x"
    )


def test_cli_run_goes_through_the_registered_backend(monkeypatch, fake):
    from typer.testing import CliRunner

    from dcpy.lifecycle.launch._cli import app

    monkeypatch.setenv("DAGSTER_URL", URL)
    monkeypatch.setattr(dagster, "http_transport", fake)
    request = '{"product": "template"}'
    first = CliRunner().invoke(app, ["run", "build", request])
    second = CliRunner().invoke(app, ["run", "build", request])
    assert first.exit_code == 0, first.output
    assert "already queued or running" in second.output
    assert len(fake.launches) == 1

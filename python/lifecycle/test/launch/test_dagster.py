"""The Dagster launch helper against a fake GraphQL endpoint that keeps runs in memory."""

import json
import re
import uuid
from unittest import mock

import pytest
from typer.testing import CliRunner

from dcpy.lifecycle.launch import BuildRequest, IngestRequest, dagster
from dcpy.lifecycle.launch._cli import app

URL = "http://dagster.test"


class FakeDagster:
    """Answers the helper's three operations the way Dagster's GraphQL API does."""

    def __init__(self):
        self.runs: list[dict] = []  # newest last
        self.launches: list[dict] = []
        self.calls: list[tuple[str, dict]] = []

    def __call__(self, url: str, query: str, variables: dict) -> dict:
        assert url == URL
        match = re.search(r"\b(launchRun|runsOrError|runOrError)\b", query)
        assert match
        op = match[1]
        self.calls.append((op, variables))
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


@pytest.fixture
def fake() -> FakeDagster:
    return FakeDagster()


@pytest.fixture
def client(fake) -> dagster.DagsterClient:
    return dagster.DagsterClient(URL, public_url="https://dag.example", transport=fake)


def test_request_hash_ignores_spelled_out_defaults():
    short = dagster.request_hash("build", {"product": "template"})
    long = dagster.request_hash(
        "build", BuildRequest(product="template", recipe_file="recipe")
    )
    assert short == long
    assert short != dagster.request_hash("build", {"product": "pluto"})
    # Same request, different job: different runs.
    assert short != dagster.request_hash(
        "publish", {"product": "template", "version": "x"}
    )


def test_request_is_validated_before_anything_is_sent(client, fake):
    with pytest.raises(ValueError, match="git_ref is not supported"):
        client.launch("build", {"product": "template", "git_ref": "main"})
    with pytest.raises(ValueError, match="Unknown job"):
        client.launch("grid", {})
    assert fake.calls == []


def test_launch_sends_config_and_tags(client, fake):
    run = client.launch("build", {"product": "template"})

    assert not run.existing
    assert run.url == f"https://dag.example/runs/{run.run_id}"
    (params,) = fake.launches
    assert params["selector"]["jobName"] == "build"
    assert params["runConfigData"] == {
        "ops": {
            "plan": {
                "config": {
                    "request": {
                        "product": "template",
                        "version": None,
                        "recipe_file": "recipe",
                        "git_ref": None,
                    }
                }
            }
        }
    }
    tags = {t["key"]: t["value"] for t in params["executionMetadata"]["tags"]}
    assert tags == {
        "request_hash": dagster.request_hash("build", {"product": "template"}),
        "product": "template",
    }


def test_ingest_is_tagged_with_its_template(client, fake):
    client.launch("ingest", IngestRequest(template="dcp_pluto", version="25v1"))
    (params,) = fake.launches
    assert params["runConfigData"]["ops"]["run_ingest"]["config"]["request"][
        "template"
    ] == ("dcp_pluto")
    tags = {t["key"]: t["value"] for t in params["executionMetadata"]["tags"]}
    assert set(tags) == {"request_hash", "template"}


def test_identical_launch_returns_the_run_in_flight(client, fake):
    first = client.launch("build", {"product": "template"})
    again = client.launch("build", {"product": "template", "recipe_file": "recipe"})

    assert again.run_id == first.run_id
    assert again.existing
    assert len(fake.launches) == 1
    assert client.active_run("build", {"product": "template"}).run_id == first.run_id

    # A different request still launches.
    other = client.launch("build", {"product": "template", "version": "24Q4"})
    assert other.run_id != first.run_id
    assert len(fake.launches) == 2


@pytest.mark.parametrize("status", ["SUCCESS", "FAILURE", "CANCELED", "CANCELING"])
def test_finished_run_doesnt_block_a_new_one(client, fake, status):
    first = client.launch("build", {"product": "template"})
    fake.runs[0]["status"] = status

    assert client.active_run("build", {"product": "template"}) is None
    again = client.launch("build", {"product": "template"})
    assert again.run_id != first.run_id
    assert not again.existing


def test_runs_lists_newest_first_by_tag(client):
    a = client.launch("build", {"product": "template"})
    client.launch("build", {"product": "pluto"})
    b = client.launch("publish", {"product": "template", "version": "24Q3"})

    assert [r.run_id for r in client.runs(tags={"product": "template"})] == [
        b.run_id,
        a.run_id,
    ]


def test_wait_polls_until_terminal(client, fake):
    run = client.launch("build", {"product": "template"})
    statuses = iter(["STARTED", "SUCCESS"])

    def advance(_):
        fake.runs[0]["status"] = next(statuses)

    with mock.patch.object(dagster.time, "sleep", side_effect=advance):
        done = client.wait(run.run_id, poll=0)
    assert done.status == "SUCCESS"


def test_launch_failure_raises(client, fake):
    fake._launchRun = lambda _: {
        "__typename": "RunConfigValidationInvalid",
        "errors": [{"message": "bad"}],
    }
    with pytest.raises(dagster.LaunchError, match="bad"):
        client.launch("build", {"product": "template"})


def test_url_from_env(monkeypatch, fake):
    monkeypatch.delenv("DAGSTER_URL", raising=False)
    with pytest.raises(dagster.LaunchError, match="DAGSTER_URL"):
        dagster.DagsterClient(transport=fake)
    monkeypatch.setenv("DAGSTER_URL", URL + "/")
    monkeypatch.delenv("DAGSTER_PUBLIC_URL", raising=False)
    c = dagster.DagsterClient(transport=fake)
    assert c.run_url("x") == f"{URL}/runs/x"


def test_cli_run_launches_once(monkeypatch, fake):
    monkeypatch.setenv("DAGSTER_URL", URL)
    monkeypatch.setattr(dagster, "http_transport", fake)
    runner = CliRunner()
    request = json.dumps({"product": "template"})

    first = runner.invoke(app, ["run", "build", request])
    second = runner.invoke(app, ["run", "build", request])

    assert first.exit_code == 0, first.output
    assert second.exit_code == 0, second.output
    assert "already queued or running" in second.output
    assert len(fake.launches) == 1

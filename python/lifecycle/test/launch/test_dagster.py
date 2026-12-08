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
    """Answers the helper's operations the way Dagster's GraphQL API does."""

    def __init__(self):
        self.runs: list[dict] = []  # newest last
        self.launches: list[dict] = []
        self.calls: list[tuple[str, dict]] = []
        self.partitions: dict[tuple[str, ...], list[str]] = {}  # asset path -> keys
        self.step_stats: dict[str, list[dict]] = {}  # run id -> stepStats
        self.materialized: dict[tuple[str, ...], list[str]] = {}  # of those keys

    def __call__(self, url: str, query: str, variables: dict) -> dict:
        assert url == URL
        match = re.search(
            r"\b(launchRun|runsOrError|runOrError|assetNodeOrError)\b", query
        )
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
        if "runIds" in f:  # step stats
            return {
                "__typename": "Runs",
                "results": [
                    {
                        "runId": r["runId"],
                        "stepStats": self.step_stats.get(r["runId"], []),
                    }
                    for r in self.runs
                    if r["runId"] in f["runIds"]
                ],
            }
        tags = {t["key"]: t["value"] for t in f.get("tags", [])}
        found = [
            r
            for r in reversed(self.runs)
            if tags.items() <= {t["key"]: t["value"] for t in r["tags"]}.items()
            and r["jobName"] == f.get("pipelineName", r["jobName"])
            and r["status"] in f.get("statuses", [r["status"]])
        ]
        return {"__typename": "Runs", "results": found[: variables["limit"]]}

    def _assetNodeOrError(self, variables: dict) -> dict:
        path = tuple(variables["assetKey"]["path"])
        if path not in self.partitions:
            return {"__typename": "AssetNotFoundError", "message": f"{path} not found"}
        keys = self.partitions[path]
        done = self.materialized.get(path, [])
        return {
            "__typename": "AssetNode",
            "partitionKeys": keys,
            "assetPartitionStatuses": {
                "__typename": "DefaultPartitionStatuses",
                # Dagster doesn't promise partition order here.
                "materializedPartitions": sorted(done, reverse=True),
            },
        }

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
                        "config": {},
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


### build config
RECIPE_WITH_CONFIG = """
name: t
product: cfg
inputs: {datasets: []}
config:
  fix: {type: bool, default: false, description: Fix it}
  mode: {type: choice, default: fast, options: [fast, slow], description: Mode}
"""


@pytest.fixture
def products_dir(tmp_path, monkeypatch):
    from dcpy.lifecycle.builds import plan

    (tmp_path / "cfg").mkdir()
    (tmp_path / "cfg" / "recipe.yml").write_text(RECIPE_WITH_CONFIG)
    (tmp_path / "plain").mkdir()
    (tmp_path / "plain" / "recipe.yml").write_text(
        "name: t\nproduct: plain\ninputs: {datasets: []}\n"
    )
    monkeypatch.setattr(plan, "PRODUCTS_DIR", tmp_path)
    return tmp_path


def _tags(params: dict) -> dict:
    return {t["key"]: t["value"] for t in params["executionMetadata"]["tags"]}


def test_build_config_is_part_of_the_request_hash(products_dir):
    plain = dagster.request_hash("build", {"product": "cfg"})
    assert plain == dagster.request_hash("build", {"product": "cfg", "config": {}})
    fixed = dagster.request_hash("build", {"product": "cfg", "config": {"fix": True}})
    assert fixed != plain
    # Key order doesn't matter.
    assert dagster.request_hash(
        "build", {"product": "cfg", "config": {"fix": True, "mode": "slow"}}
    ) == dagster.request_hash(
        "build", {"product": "cfg", "config": {"mode": "slow", "fix": True}}
    )


@pytest.mark.parametrize(
    "product, config, match",
    [
        ("cfg", {"nope": True}, "'nope' isn't declared"),
        ("cfg", {"fix": "yes"}, "'fix' must be a bool"),
        ("cfg", {"mode": "medium"}, "'mode' must be one of"),
        ("plain", {"fix": True}, "'fix' isn't declared"),
    ],
)
def test_build_config_is_checked_against_the_recipe(
    products_dir, client, fake, product, config, match
):
    with pytest.raises(ValueError, match=match):
        client.launch("build", {"product": product, "config": config})
    assert fake.calls == []


def test_build_config_without_the_recipe_here_is_left_to_planning(products_dir):
    dagster.validate("build", {"product": "elsewhere", "config": {"x": 1}})
    tags = dagster.run_tags("build", {"product": "elsewhere", "config": {"x": 1}})
    assert tags["config"] == "custom"


def test_non_default_config_is_tagged_custom(products_dir, client, fake):
    client.launch("build", {"product": "cfg"})
    client.launch("build", {"product": "cfg", "config": {"mode": "slow"}})
    default, custom = (_tags(p) for p in fake.launches)
    assert "config" not in default
    assert custom["config"] == "custom"
    request = fake.launches[1]["runConfigData"]["ops"]["plan"]["config"]["request"]
    assert request["config"] == {"mode": "slow"}
    assert "config" not in dagster.run_tags(
        "build", {"product": "cfg", "config": {"fix": False}}
    )


def test_config_equal_to_defaults_hashes_as_no_config(products_dir):
    no_config = dagster.request_hash("build", {"product": "cfg"})
    for config in ({}, {"fix": False}, {"fix": False, "mode": "fast"}):
        assert no_config == dagster.request_hash(
            "build", {"product": "cfg", "config": config}
        )
    assert no_config != dagster.request_hash(
        "build", {"product": "cfg", "config": {"fix": True}}
    )
    # Mixed: only the non-default value counts.
    assert dagster.request_hash(
        "build", {"product": "cfg", "config": {"fix": True, "mode": "fast"}}
    ) == dagster.request_hash("build", {"product": "cfg", "config": {"fix": True}})


def test_float_config_hashes_by_value(products_dir):
    (products_dir / "cfg" / "recipe.yml").write_text(
        RECIPE_WITH_CONFIG
        + "  tol: {type: float, default: 2.0, description: Tolerance}\n"
    )
    no_config = dagster.request_hash("build", {"product": "cfg"})
    # 2 is the default 2.0, as JSON would write it
    assert no_config == dagster.request_hash(
        "build", {"product": "cfg", "config": {"tol": 2}}
    )
    assert dagster.request_hash(
        "build", {"product": "cfg", "config": {"tol": 3}}
    ) == dagster.request_hash("build", {"product": "cfg", "config": {"tol": 3.0}})


def test_spelled_out_default_dedupes_with_no_config(products_dir, client, fake):
    first = client.launch("build", {"product": "cfg"})
    again = client.launch("build", {"product": "cfg", "config": {"fix": False}})
    assert again.existing and again.run_id == first.run_id
    assert len(fake.launches) == 1


def test_config_without_the_recipe_hashes_as_given(products_dir):
    assert dagster.request_hash(
        "build", {"product": "elsewhere", "config": {"x": False}}
    ) != dagster.request_hash("build", {"product": "elsewhere"})


def test_cli_run_takes_config(monkeypatch, fake, products_dir):
    monkeypatch.setenv("DAGSTER_URL", URL)
    monkeypatch.setattr(dagster, "http_transport", fake)
    result = CliRunner().invoke(
        app,
        [
            "run",
            "build",
            '{"product": "cfg"}',
            "--config",
            "fix=true",
            "-c",
            "mode=slow",
        ],
        catch_exceptions=False,
    )
    assert result.exit_code == 0, result.output
    (params,) = fake.launches
    request = params["runConfigData"]["ops"]["plan"]["config"]["request"]
    assert request["config"] == {"fix": True, "mode": "slow"}
    assert _tags(params)["config"] == "custom"


def test_cli_run_config_is_for_builds(monkeypatch, fake, products_dir):
    monkeypatch.setenv("DAGSTER_URL", URL)
    result = CliRunner().invoke(
        app, ["run", "publish", '{"product": "cfg", "version": "1"}', "-c", "a=1"]
    )
    assert result.exit_code == 2  # a usage error, before anything is sent
    assert fake.calls == []
    import typer

    from dcpy.lifecycle.launch import _cli

    with pytest.raises(typer.BadParameter, match="--config is for build requests"):
        _cli._config("publish", {"product": "cfg", "version": "1"}, ["a=1"])


def test_published_versions_are_materialized_partitions(fake, client):
    # The grid adds partitions for expected versions, 26v2 and 26v3 ahead of today: never
    # materialized, so never published.
    pluto = ("pluto", "published")
    fake.partitions = {
        pluto: ["25v1", "25v2", "26v1", "26v2", "26v3"],
        ("zoning", "published"): ["2026-01-01"],
    }
    fake.materialized = {pluto: ["26v1", "25v1", "25v2"]}
    assert client.published_versions("pluto") == ["25v1", "25v2", "26v1"]
    assert client.published_versions("zoning") == []  # grid only
    assert client.partition_keys(list(pluto)) == [
        "25v1",
        "25v2",
        "26v1",
        "26v2",
        "26v3",
    ]
    with pytest.raises(dagster.LaunchError, match="nope/published"):
        client.published_versions("nope")


def test_materialized_partitions_need_default_statuses(client):
    def transport(url, query, variables):
        return {
            "assetNodeOrError": {
                "__typename": "AssetNode",
                "partitionKeys": ["2026-01-01"],
                "assetPartitionStatuses": {"__typename": "TimePartitionStatuses"},
            }
        }

    client._transport = transport
    with pytest.raises(dagster.LaunchError, match="TimePartitionStatuses"):
        client.materialized_partition_keys(["x", "published"])


def _step(key, status, start, end=None):
    return {"stepKey": key, "status": status, "startTime": start, "endTime": end}


def test_current_step():
    assert dagster.current_step([]) is None
    done = [_step("plan", "SUCCESS", 1, 2), _step("load", "SUCCESS", 2, 5)]
    assert dagster.current_step(done) == "load"  # the last to finish
    assert (
        dagster.current_step([*done, _step("package", "IN_PROGRESS", 6)]) == "package"
    )
    # Two in progress: the latest started.
    both = [_step("a", "IN_PROGRESS", 3), _step("b", "IN_PROGRESS", 4)]
    assert dagster.current_step(both) == "b"
    # Started, not ended, no status yet: in progress.
    assert dagster.current_step([*done, _step("qa", None, 7)]) == "qa"


def test_current_steps_in_one_query(fake, client):
    a = client.launch("build", {"product": "template"})
    b = client.launch("build", {"product": "pluto"})
    fake.step_stats = {
        a.run_id: [_step("plan", "SUCCESS", 1, 2), _step("load", "IN_PROGRESS", 3)],
        b.run_id: [],
    }
    fake.calls.clear()
    assert client.current_steps([a.run_id, b.run_id, "unknown"]) == {
        a.run_id: "load",
        b.run_id: None,
    }
    assert len(fake.calls) == 1
    assert client.current_steps([]) == {}
    assert len(fake.calls) == 1  # nothing to ask

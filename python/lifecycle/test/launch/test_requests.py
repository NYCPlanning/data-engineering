"""Launching requests (dcpy.lifecycle.launch.requests) on a run backend: validation, the request
hash, tags, dedupe, build config, the backend registry and the CLI, against an in-memory
backend."""

import json
import uuid
from dataclasses import dataclass, field

import pytest
from typer.testing import CliRunner

from dcpy.lifecycle import launch
from dcpy.lifecycle.launch import (
    BuildRequest,
    IngestRequest,
    LaunchError,
    Run,
    RunStatus,
    requests,
    runs,
)
from dcpy.lifecycle.launch._cli import app


@dataclass
class Launched:
    run_id: str
    job: str
    request: dict
    tags: dict[str, str]
    status: RunStatus = RunStatus.queued
    step: str | None = None


@dataclass
class FakeBackend:
    """A RunBackend keeping runs in memory, newest last."""

    launched: list[Launched] = field(default_factory=list)
    calls: list[str] = field(default_factory=list)

    def _run(self, r: Launched) -> Run:
        return Run(
            run_id=r.run_id,
            job=r.job,
            status=r.status,
            url=f"http://runs.test/{r.run_id}",
            tags=dict(r.tags),
            current_step=r.step,
        )

    def _matching(self, tags, job, active_only=False) -> list[Launched]:
        return [
            r
            for r in reversed(self.launched)
            if (tags or {}).items() <= r.tags.items()
            and (job is None or r.job == job)
            and (not active_only or r.status in runs.ACTIVE_STATUSES)
        ]

    def launch(self, job, request, tags):
        self.calls.append("launch")
        r = Launched(str(uuid.uuid4()), job, request, dict(tags))
        self.launched.append(r)
        return self._run(r)

    def active_run(self, job, tags):
        self.calls.append("active_run")
        found = self._matching(tags, job, active_only=True)
        return self._run(found[0]) if found else None

    def runs(self, tags=None, job=None, limit=20):
        return [self._run(r) for r in self._matching(tags, job)[:limit]]

    def run(self, run_id):
        for r in self.launched:
            if r.run_id == run_id:
                return self._run(r)
        raise LaunchError(f"no run {run_id}")

    def wait(self, run_id, timeout=3600, poll=5):
        for r in self.launched:
            if r.run_id == run_id:
                r.status = RunStatus.succeeded
        return self.run(run_id)


@pytest.fixture
def backend(monkeypatch) -> FakeBackend:
    fake = FakeBackend()
    monkeypatch.setattr(runs, "_factory", lambda: fake)
    return fake


### the registry
def test_no_backend_registered(monkeypatch):
    monkeypatch.setattr(runs, "_factory", None)
    with pytest.raises(LaunchError, match="No run backend is registered"):
        launch.get_backend()


def test_register_backend_is_lazy(monkeypatch):
    monkeypatch.setattr(runs, "_factory", None)
    built = []

    def factory():
        built.append(1)
        return FakeBackend()

    launch.register_backend(factory, origin="tests")
    try:
        assert built == []  # registering builds nothing
        assert isinstance(launch.get_backend(), FakeBackend)
        assert built == [1]
        assert runs.backend_origin() == "tests"
    finally:
        launch.clear_backend()


def test_run_is_active_while_queued_or_running():
    def run(status):
        return Run(run_id="r", job="build", status=status, url="u")

    assert run(RunStatus.queued).active and run(RunStatus.running).active
    for status in (RunStatus.succeeded, RunStatus.failed, RunStatus.canceled):
        assert not run(status).active


### requests
def test_request_hash_ignores_spelled_out_defaults():
    short = launch.request_hash("build", {"product": "template"})
    long = launch.request_hash(
        "build", BuildRequest(product="template", recipe_file="recipe")
    )
    assert short == long
    assert short != launch.request_hash("build", {"product": "pluto"})
    # A build from a build has that build's version, given or not.
    from_build = {"product": "template", "from_build": "20261205T1432-24Q3"}
    assert launch.request_hash("build", from_build) == launch.request_hash(
        "build", {**from_build, "version": "24Q3"}
    )
    assert launch.request_hash("build", from_build) != launch.request_hash(
        "build", {"product": "template", "version": "24Q3"}
    )
    # A promote's review request is on by default, so spelling it out is the same request.
    promote = {"product": "template", "build_id": "20261205T1432-2025"}
    assert launch.request_hash("promote", promote) == launch.request_hash(
        "promote", {**promote, "request_review": True}
    )
    assert launch.request_hash("promote", promote) != launch.request_hash(
        "promote", {**promote, "request_review": False}
    )
    # Same request, different job: different runs.
    assert short != launch.request_hash(
        "publish", {"product": "template", "version": "x"}
    )


def test_request_is_validated_before_anything_is_sent(backend):
    with pytest.raises(ValueError, match="git_ref is not supported"):
        launch.launch("build", {"product": "template", "git_ref": "main"})
    with pytest.raises(ValueError, match="Unknown job"):
        launch.launch("grid", {})
    assert backend.calls == []


def test_launch_sends_the_request_and_tags(backend):
    run = launch.launch("build", {"product": "template"})
    assert not run.existing
    (launched,) = backend.launched
    assert launched.job == "build"
    assert launched.request == {
        "product": "template",
        "version": None,
        "recipe_file": "recipe",
        "config": {},
        "git_ref": None,
        "from_build": None,
    }
    assert launched.tags == {
        "request_hash": launch.request_hash("build", {"product": "template"}),
        "product": "template",
    }


def test_ingest_is_tagged_with_its_template(backend):
    launch.launch("ingest", IngestRequest(template="dcp_pluto", version="25v1"))
    (launched,) = backend.launched
    assert set(launched.tags) == {"request_hash", "template"}
    assert launched.tags["template"] == "dcp_pluto"


def test_identical_launch_returns_the_run_in_flight(backend):
    first = launch.launch("build", {"product": "template"})
    again = launch.launch("build", {"product": "template", "recipe_file": "recipe"})
    assert again.run_id == first.run_id and again.existing
    assert len(backend.launched) == 1
    assert launch.active_run("build", {"product": "template"}).run_id == first.run_id

    other = launch.launch("build", {"product": "template", "version": "24Q4"})
    assert other.run_id != first.run_id
    assert len(backend.launched) == 2


@pytest.mark.parametrize(
    "status", [RunStatus.succeeded, RunStatus.failed, RunStatus.canceled]
)
def test_finished_run_doesnt_block_a_new_one(backend, status):
    first = launch.launch("build", {"product": "template"})
    backend.launched[0].status = status
    assert launch.active_run("build", {"product": "template"}) is None
    again = launch.launch("build", {"product": "template"})
    assert again.run_id != first.run_id and not again.existing


def test_an_explicit_backend_wins(backend):
    other = FakeBackend()
    launch.launch("build", {"product": "template"}, other)
    assert len(other.launched) == 1 and backend.launched == []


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


def test_build_config_is_part_of_the_request_hash(products_dir):
    plain = launch.request_hash("build", {"product": "cfg"})
    assert plain == launch.request_hash("build", {"product": "cfg", "config": {}})
    fixed = launch.request_hash("build", {"product": "cfg", "config": {"fix": True}})
    assert fixed != plain
    assert launch.request_hash(
        "build", {"product": "cfg", "config": {"fix": True, "mode": "slow"}}
    ) == launch.request_hash(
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
    products_dir, backend, product, config, match
):
    with pytest.raises(ValueError, match=match):
        launch.launch("build", {"product": product, "config": config})
    assert backend.calls == []


def test_build_config_without_the_recipe_here_is_left_to_planning(products_dir):
    launch.validate("build", {"product": "elsewhere", "config": {"x": 1}})
    tags = launch.run_tags("build", {"product": "elsewhere", "config": {"x": 1}})
    assert tags["config"] == "custom"


def test_non_default_config_is_tagged_custom(products_dir, backend):
    launch.launch("build", {"product": "cfg"})
    launch.launch("build", {"product": "cfg", "config": {"mode": "slow"}})
    default, custom = backend.launched
    assert "config" not in default.tags
    assert custom.tags["config"] == "custom"
    assert custom.request["config"] == {"mode": "slow"}
    assert "config" not in launch.run_tags(
        "build", {"product": "cfg", "config": {"fix": False}}
    )


def test_config_equal_to_defaults_hashes_as_no_config(products_dir):
    no_config = launch.request_hash("build", {"product": "cfg"})
    for config in ({}, {"fix": False}, {"fix": False, "mode": "fast"}):
        assert no_config == launch.request_hash(
            "build", {"product": "cfg", "config": config}
        )
    assert no_config != launch.request_hash(
        "build", {"product": "cfg", "config": {"fix": True}}
    )
    assert launch.request_hash(
        "build", {"product": "cfg", "config": {"fix": True, "mode": "fast"}}
    ) == launch.request_hash("build", {"product": "cfg", "config": {"fix": True}})


def test_float_config_hashes_by_value(products_dir):
    (products_dir / "cfg" / "recipe.yml").write_text(
        RECIPE_WITH_CONFIG
        + "  tol: {type: float, default: 2.0, description: Tolerance}\n"
    )
    no_config = launch.request_hash("build", {"product": "cfg"})
    assert no_config == launch.request_hash(
        "build", {"product": "cfg", "config": {"tol": 2}}
    )
    assert launch.request_hash(
        "build", {"product": "cfg", "config": {"tol": 3}}
    ) == launch.request_hash("build", {"product": "cfg", "config": {"tol": 3.0}})


def test_spelled_out_default_dedupes_with_no_config(products_dir, backend):
    first = launch.launch("build", {"product": "cfg"})
    again = launch.launch("build", {"product": "cfg", "config": {"fix": False}})
    assert again.existing and again.run_id == first.run_id
    assert len(backend.launched) == 1


def test_config_without_the_recipe_hashes_as_given(products_dir):
    assert launch.request_hash(
        "build", {"product": "elsewhere", "config": {"x": False}}
    ) != launch.request_hash("build", {"product": "elsewhere"})


### the CLI
def test_cli_run_launches_once(backend):
    runner = CliRunner()
    request = json.dumps({"product": "template"})
    first = runner.invoke(app, ["run", "build", request])
    second = runner.invoke(app, ["run", "build", request])
    assert first.exit_code == 0, first.output
    assert second.exit_code == 0, second.output
    assert "already queued or running" in second.output
    assert len(backend.launched) == 1


def test_cli_run_waits(backend):
    result = CliRunner().invoke(
        app, ["run", "build", '{"product": "template"}', "--wait"]
    )
    assert result.exit_code == 0, result.output
    assert result.output.strip().endswith(": succeeded")


def test_cli_run_without_a_backend(monkeypatch):
    monkeypatch.setattr(runs, "_factory", None)
    result = CliRunner().invoke(app, ["run", "build", '{"product": "template"}'])
    assert result.exit_code != 0
    assert "No run backend is registered" in str(result.exception)


def test_cli_run_takes_config(backend, products_dir):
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
    (launched,) = backend.launched
    assert launched.request["config"] == {"fix": True, "mode": "slow"}
    assert launched.tags["config"] == "custom"


def test_cli_run_config_is_for_builds(backend, products_dir):
    import typer

    from dcpy.lifecycle.launch import _cli

    result = CliRunner().invoke(
        app, ["run", "publish", '{"product": "cfg", "version": "1"}', "-c", "a=1"]
    )
    assert result.exit_code == 2  # a usage error, before anything is sent
    assert backend.calls == []
    with pytest.raises(typer.BadParameter, match="--config is for build requests"):
        _cli._config("publish", {"product": "cfg", "version": "1"}, ["a=1"])


def test_requests_module_is_what_the_package_exports():
    assert launch.launch is requests.launch
    assert launch.CONFIG_TAG == ("config", "custom")

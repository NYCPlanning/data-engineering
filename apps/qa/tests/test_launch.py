"""The launch page: forms from the request models, and launching through dcpy's helper against a
fake Dagster GraphQL endpoint."""

import uuid

import pytest
from streamlit.testing.v1 import AppTest

from dcpy.lifecycle.launch import choices, dagster
from pages.launch import helpers

PAGE = "from pages.launch.launch import launch\nlaunch()"


def _no_choices(job, name, product):
    return None


def test_form_fields_follow_the_schema():
    fields = {f.name: f for f in helpers.form_fields("build", options=_no_choices)}
    assert list(fields) == ["product", "version", "recipe_file", "git_ref"]
    assert fields["product"].required
    assert fields["recipe_file"].default == "recipe"
    assert fields["git_ref"].disabled

    ingest = {f.name: f for f in helpers.form_fields("ingest", options=_no_choices)}
    assert {"version", "source_version"} <= set(ingest)
    assert ingest["push"].kind == "bool" and ingest["push"].default is True

    publish = {f.name: f for f in helpers.form_fields("publish", options=_no_choices)}
    assert publish["draft_revision_num"].kind == "int"


def test_form_fields_use_choices():
    def opts(job, name, product):
        if name == "destination_ids" and product == "pluto":
            return ["socrata", "bytes"]
        return None

    fields = {f.name: f for f in helpers.form_fields("distribute", "pluto", opts)}
    assert fields["destination_ids"].kind == "multichoice"
    assert fields["destination_ids"].options == ("socrata", "bytes")
    assert fields["destination_tags"].kind == "list"


def test_request_values():
    fields = helpers.form_fields("publish", options=_no_choices)
    values = helpers.request_values(
        fields,
        {"product": "pluto", "version": " 25v1 ", "draft_revision_num": "2"},
    )
    assert values == {"product": "pluto", "version": "25v1", "draft_revision_num": 2}

    build = helpers.form_fields("build", options=_no_choices)
    assert "git_ref" not in helpers.request_values(
        build, {"product": "x", "git_ref": "main"}
    )


class FakeDagster:
    def __init__(self):
        self.runs: list[dict] = []

    def __call__(self, url, query, variables):
        if "launchRun" in query:
            params = variables["params"]
            run = {
                "runId": str(uuid.uuid4()),
                "jobName": params["selector"]["jobName"],
                "status": "QUEUED",
                "creationTime": 1.0,
                "tags": params["executionMetadata"]["tags"],
            }
            self.runs.append(run)
            return {"launchRun": {"__typename": "LaunchRunSuccess", "run": run}}
        f = variables["filter"]
        want = {t["key"]: t["value"] for t in f.get("tags", [])}
        found = [
            r
            for r in reversed(self.runs)
            if want.items() <= {t["key"]: t["value"] for t in r["tags"]}.items()
            and r["status"] in f.get("statuses", [r["status"]])
        ]
        return {"runsOrError": {"__typename": "Runs", "results": found}}


@pytest.fixture
def fake(monkeypatch) -> FakeDagster:
    fake = FakeDagster()
    monkeypatch.setenv("DAGSTER_URL", "http://dagster.test")
    monkeypatch.setattr(dagster, "http_transport", fake)
    # The dropdowns read the repo, and ingest_templates/ is relative to the working directory.
    monkeypatch.setattr(choices, "ingest_templates", lambda: ["dcp_template"])
    monkeypatch.setattr(choices, "templates_taking_version", lambda: [])
    monkeypatch.setattr(choices, "products", lambda: ["template"])
    monkeypatch.setattr(choices, "recipe_files", lambda product: ["recipe"])
    return fake


def _launch_button(at: AppTest):
    return next(b for b in at.button if b.label == "Launch")


def test_page_launches_once_and_disables(fake):
    at = AppTest.from_string(PAGE, default_timeout=60).run()
    assert not at.exception
    assert _launch_button(at).disabled  # nothing chosen yet

    at.radio(key="launch_job").set_value("build").run()
    at.selectbox(key="launch_build_product").set_value("template").run()
    assert not _launch_button(at).disabled
    assert at.text_input(key="launch_build_git_ref").disabled

    _launch_button(at).click().run()
    assert not at.exception
    assert len(fake.runs) == 1
    run_id = fake.runs[0]["runId"]
    # The run is queued: the button is off and links to it.
    assert _launch_button(at).disabled
    assert any(run_id in i.value for i in at.info)
    # Recent runs lists it.
    assert run_id in at.dataframe[0].value["run"].iloc[0]

    fake.runs[0]["status"] = "SUCCESS"
    at.run()
    assert not _launch_button(at).disabled


def test_page_without_dagster_url(monkeypatch):
    monkeypatch.delenv("DAGSTER_URL", raising=False)
    at = AppTest.from_string(PAGE, default_timeout=60).run()
    assert "DAGSTER_URL" in at.error[0].value

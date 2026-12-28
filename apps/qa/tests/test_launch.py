"""The lifecycle pages: forms from the request models, promoting a build from a list, and
launching through dcpy's launch helper against a fake run backend. Also the routing: the
QA app at /, the lifecycle index at /lifecycle, a page per job at /lifecycle-<job>."""

import uuid
from datetime import datetime
from pathlib import Path

import pytest
import streamlit as st
from streamlit.proto.WidgetStates_pb2 import WidgetState
from streamlit.testing.v1 import AppTest
from streamlit.testing.v1.element_tree import Selectbox

from dcpy.lifecycle import launch, product_versions
from dcpy.lifecycle.launch import Run, RunStatus, choices
from dcpy.product_metadata.models.metadata.org import Cadence
from pages.launch import helpers, routes


def _page(job: str) -> AppTest:
    script = f"from pages.launch.launch import job_page\njob_page({job!r})"
    return AppTest.from_string(script, default_timeout=60)


INDEX = str(Path(__file__).resolve().parent.parent / "src" / "index.py")


def _no_choices(job, name, product):
    return None


def test_form_fields_follow_the_schema():
    fields = {f.name: f for f in helpers.form_fields("build", options=_no_choices)}
    assert list(fields) == [
        "product",
        "version",
        "recipe_file",
        "git_ref",
        "from_build",
    ]
    assert fields["product"].required
    assert fields["recipe_file"].default == "recipe"
    assert fields["git_ref"].disabled

    ingest = {f.name: f for f in helpers.form_fields("ingest", options=_no_choices)}
    assert {"version", "source_version"} <= set(ingest)
    # push is asked as its opposite: a dry run, off by default.
    assert "push" not in ingest
    dry_run = ingest["dry_run"]
    assert (dry_run.kind, dry_run.default, dry_run.inverts) == ("bool", False, "push")
    assert "archive nothing" in dry_run.help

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


def test_product_choices_per_job(monkeypatch):
    monkeypatch.setattr(choices, "products", lambda: ["pluto", "zoning"])
    monkeypatch.setattr(choices, "product_folders", lambda: ["pluto"])
    monkeypatch.setattr(choices, "ingest_templates", lambda: ["dcp_mappluto"])
    # Built, promoted and published here: only products with a folder under products/.
    for job in ["build", "promote", "publish"]:
        assert helpers._options(job, "product", None) == ["pluto"]
    # Distribute also takes metadata-only products.
    assert helpers._options("distribute", "product", None) == ["pluto", "zoning"]
    # Ingest: templates only.
    assert helpers._options("ingest", "template", None) == ["dcp_mappluto"]
    assert helpers._options("ingest", "product", None) is None  # not an ingest field
    assert "product" not in {
        f.name for f in helpers.form_fields("ingest", options=_no_choices)
    }


def test_ingest_mode_only_with_choices(monkeypatch):
    modes = {"dcp_pop_acs2010_housing": ["append", "update_column"], "dcp_mappluto": []}
    monkeypatch.setattr(choices, "template_modes", lambda template: modes[template])
    monkeypatch.setattr(choices, "ingest_templates", lambda: sorted(modes))
    assert helpers._options("ingest", "mode", "dcp_pop_acs2010_housing") == [
        "append",
        "update_column",
    ]

    def names(template):
        return [f.name for f in helpers.form_fields("ingest", template)]

    fields = {
        f.name: f for f in helpers.form_fields("ingest", "dcp_pop_acs2010_housing")
    }
    assert fields["mode"].kind == "choice"
    assert fields["mode"].options == ("append", "update_column")
    assert not fields["mode"].required
    # Hidden for a template without modes, and before a template is picked.
    assert "mode" not in names("dcp_mappluto")
    assert "mode" not in names(None)


@pytest.mark.parametrize(
    ("typed", "slug"),
    [
        ("fixes", "fixes"),
        ("Fixes: bad BBLs!", "fixes-bad-bbls"),
        ("  rerun   after  QA ", "rerun-after-qa"),
        ("2026 re-run", "2026-re-run"),
        ("café façade", "cafe-facade"),
        ("--already-a_slug--", "already-a-slug"),
        ("!!!", ""),
        ("", ""),
    ],
)
def test_slugify(typed, slug):
    assert helpers.slugify(typed) == slug


def test_slugify_keeps_the_limit():
    assert helpers.slugify("a" * 60) == "a" * 50
    # Cut at the limit, then no trailing dash.
    assert helpers.slugify("a" * 49 + " b") == "a" * 49
    assert len(helpers.slugify("ﬁ" * 50)) == 50  # a ligature becomes two letters


@pytest.mark.parametrize(
    ("name", "expected"),
    [
        ("output_csv", "Output CSV"),
        ("destination_ids", "Destination IDs"),
        ("build_id", "Build ID"),
        ("draft_revision_num", "Draft revision number"),
        ("run_url", "Run URL"),
        ("id", "ID"),
        ("is_patch", "Is patch"),
        ("template", "Template"),
    ],
)
def test_label(name, expected):
    assert helpers.label(name) == expected


def test_form_labels_use_label():
    for job in helpers.JOBS:
        for f in helpers.form_fields(job, options=_no_choices):
            if not f.inverts:
                assert f.label == helpers.label(f.name), (job, f.name)
    ingest = {f.name: f for f in helpers.form_fields("ingest", options=_no_choices)}
    assert ingest["output_csv"].label == "Output CSV"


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

    ingest = helpers.form_fields("ingest", options=_no_choices)
    assert helpers.request_values(ingest, {"template": "t", "dry_run": False}) == {
        "template": "t",
        "push": True,
    }
    assert helpers.request_values(ingest, {"template": "t", "dry_run": True}) == {
        "template": "t",
        "push": False,
    }


class FakeBackend:
    """A run backend (dcpy.lifecycle.launch.RunBackend) keeping runs in memory; also holds the
    fake publishing stores' drafts and published versions."""

    def __init__(self):
        # newest last: {"runId", "job", "status", "tags", "request", "step", "created"}
        self.launched: list[dict] = []
        self.drafts: dict[tuple[str, str], dict] = {}
        self.published: dict[str, dict] = {}
        self.approvals: dict[tuple[str, str], dict] = {}
        self.published_versions: list[str] = []  # newest first
        self.published_down = False
        # the product's grid
        self.product_grid: choices.GridVersions | None = None

    def _run(self, r: dict) -> Run:
        return Run(
            run_id=r["runId"],
            job=r["job"],
            status=r["status"],
            url=f"http://runs.test/runs/{r['runId']}",
            tags=dict(r["tags"]),
            current_step=r.get("step"),
            created=r["created"],
        )

    def _matching(self, tags, job, statuses=None) -> list[dict]:
        return [
            r
            for r in reversed(self.launched)
            if (tags or {}).items() <= r["tags"].items()
            and (job is None or r["job"] == job)
            and (statuses is None or r["status"] in statuses)
        ]

    def launch(self, job, request, tags):
        r = {
            "runId": str(uuid.uuid4()),
            "job": job,
            "status": RunStatus.queued,
            "tags": dict(tags),
            "request": request,
            "created": 1.0,
        }
        self.launched.append(r)
        return self._run(r)

    def active_run(self, job, tags):
        found = self._matching(tags, job, {RunStatus.queued, RunStatus.running})
        return self._run(found[0]) if found else None

    def runs(self, tags=None, job=None, limit=20):
        return [self._run(r) for r in self._matching(tags, job)[:limit]]

    def run(self, run_id):
        (found,) = [r for r in self.launched if r["runId"] == run_id]
        return self._run(found)

    def wait(self, run_id, timeout=3600, poll=5):
        return self.run(run_id)


# (dataset, destination id, type, tags) of the fake product's destinations.
DESTINATIONS = [
    ("ds1", "bytes", "bytes", []),
    ("ds1", "socrata", "open_data", ["prod"]),
    ("ds2", "socrata", "open_data", []),
]


def _fake_destinations(
    product,
    *,
    datasets=(),
    destination_ids=(),
    destination_tags=(),
    destination_types=(),
):
    """choices.distribute_destinations, over DESTINATIONS."""
    return [
        f"{product}.{ds}.{dest}"
        for ds, dest, type, tags in DESTINATIONS
        if (not datasets or ds in datasets)
        and (not destination_ids or dest in destination_ids)
        and (not destination_types or type in destination_types)
        and (not destination_tags or set(tags) & set(destination_tags))
    ]


@pytest.fixture
def fake(monkeypatch) -> FakeBackend:
    fake = FakeBackend()
    st.cache_data.clear()  # the page caches choices across runs, so across tests too
    # the registered run backend, restored after the test
    monkeypatch.setattr(launch.runs, "_factory", lambda: fake)
    # The dropdowns read the repo, and ingest_templates/ is relative to the working directory.
    monkeypatch.setattr(
        choices,
        "ingest_templates",
        lambda: ["dcp_gridded", "dcp_moded", "dcp_template"],
    )
    monkeypatch.setattr(
        choices,
        "ingest_grid_versions",
        lambda template: GRID if template == "dcp_gridded" else None,
    )
    monkeypatch.setattr(
        choices,
        "template_modes",
        lambda template: ["append", "update_column"] if template == "dcp_moded" else [],
    )
    monkeypatch.setattr(choices, "templates_taking_version", lambda: [])
    monkeypatch.setattr(choices, "products", lambda: ["template"])
    monkeypatch.setattr(choices, "product_folders", lambda: ["template"])
    monkeypatch.setattr(choices, "recipe_files", lambda product: ["recipe"])
    monkeypatch.setattr(choices, "datasets", lambda product: ["ds1", "ds2"])
    monkeypatch.setattr(
        choices, "destinations", lambda product: sorted({d[1] for d in DESTINATIONS})
    )
    monkeypatch.setattr(choices, "destination_tags", lambda product: ["prod"])
    monkeypatch.setattr(
        choices, "destination_types", lambda product: ["bytes", "open_data"]
    )
    monkeypatch.setattr(choices, "distribute_destinations", _fake_destinations)
    monkeypatch.setattr(
        helpers,
        "latest_builds",
        lambda product, n: [f"2026120{i}T1200-2025" for i in range(9, 0, -1)][:n],
    )
    monkeypatch.setattr(helpers, "read_build_metadata", _fake_build_metadata)
    fake.published_versions = ["25v1"]

    def published_versions(product):
        if fake.published_down:
            raise ConnectionError("the publishing store is down")
        return list(fake.published_versions)

    monkeypatch.setattr(choices, "published_versions", published_versions)
    fake.package_versions = None  # the published ones, unless a test sets them

    def package_versions(product):
        if fake.published_down:
            raise ConnectionError("the publishing store is down")
        if fake.package_versions is None:
            return list(fake.published_versions)
        return list(fake.package_versions)

    monkeypatch.setattr(choices, "package_versions", package_versions)
    monkeypatch.setattr(
        choices, "product_grid_versions", lambda product: fake.product_grid
    )
    # The product's version is checked against its scheme in product metadata (major_minor,
    # here); the fake ingest templates declare none.
    monkeypatch.setattr(
        product_versions,
        "versioning",
        lambda product, metadata_dir=None: MAJOR_MINOR,
    )
    check_version = choices.validate_version
    monkeypatch.setattr(
        choices,
        "validate_version",
        lambda job, subject, version: (
            None if job == "ingest" else check_version(job, subject, version)
        ),
    )
    fake.drafts = {}  # (version, revision) -> its build_metadata.json
    fake.published = {}  # version -> its build_metadata.json
    monkeypatch.setattr(
        helpers,
        "list_drafts",
        lambda product: sorted(
            fake.drafts,
            key=lambda d: (d[0], helpers.revision_num(d[1])),
            reverse=True,
        ),
    )
    monkeypatch.setattr(
        helpers,
        "read_draft_metadata",
        lambda product, version, revision: fake.drafts[(version, revision)],
    )
    monkeypatch.setattr(helpers, "list_published", lambda product: list(fake.published))
    monkeypatch.setattr(helpers, "draft_approvals", lambda product: fake.approvals)
    monkeypatch.setattr(
        helpers,
        "read_published_metadata",
        lambda product, version: fake.published[version],
    )
    return fake


# A recipe config like #3112's: one declared flag.
RECIPE_CONFIG = {
    "fix_pointer": {"type": "bool", "default": False, "description": "Fix the pointer"}
}


def _fake_build_metadata(product: str, build_id: str) -> dict:
    """build_metadata.json of the fake builds: 20261208 built with a non-default flag, 20261201
    unreadable, the rest with defaults."""
    if build_id.startswith("20261201"):
        raise FileNotFoundError("no build_metadata.json")
    flag = build_id.startswith("20261208")
    return {
        "timestamp": f"{build_id[:4]}-{build_id[4:6]}-{build_id[6:8]}T12:00:00",
        "version": "2025",
        "commit": "0123456789abcdef",
        "run_url": f"http://dagster.test/runs/{build_id}",
        "recipe": {
            "product": product,
            "config": RECIPE_CONFIG,
            "resolved_config": {"fix_pointer": flag},
        },
    }


MAJOR_MINOR = product_versions.ProductVersioning(
    "template", "major_minor", Cadence(per_year=4, minors=2)
)


def _launch_button(at: AppTest, job: str):
    return at.button(key=f"launch_{job}_go")


def test_job_pages_start_empty(fake):
    at = _page("ingest").run()
    assert not at.exception
    assert [t.value for t in at.title] == ["Ingest"]
    assert at.selectbox(key="launch_ingest_template").options == [
        "dcp_gridded",
        "dcp_moded",
        "dcp_template",
    ]
    for job in ["build", "distribute"]:
        at = _page(job).run()
        assert not at.exception
        assert not at.tabs
        assert _launch_button(at, job).disabled  # nothing chosen yet


def test_page_launches_once_and_disables(fake):
    at = _page("build").run()
    at.selectbox(key="launch_build_product").set_value("template").run()
    assert not _launch_button(at, "build").disabled
    assert at.text_input(key="launch_build_git_ref").disabled

    _launch_button(at, "build").click().run()
    assert not at.exception
    assert len(fake.launched) == 1
    run_id = fake.launched[0]["runId"]
    # The run is queued: the button is off, and the page links to it as launched, not as
    # someone else's matching run.
    assert _launch_button(at, "build").disabled
    assert any(f"Launched: build [{run_id}]" in s.value for s in at.success)
    assert not at.info
    # Recent runs lists it.
    assert run_id in at.dataframe[0].value["run"].iloc[0]

    fake.launched[0]["status"] = RunStatus.succeeded
    at.run()
    assert not _launch_button(at, "build").disabled


def _ingest_request(run: dict) -> dict:
    return run["request"]


def test_ingest_dry_run(fake):
    at = _page("ingest").run()
    assert not at.checkbox(key="launch_ingest_dry_run").value  # archives by default
    assert not [c for c in at.checkbox if c.key == "launch_ingest_push"]
    at.selectbox(key="launch_ingest_template").set_value("dcp_template").run()
    _launch_button(at, "ingest").click().run()
    assert not at.exception
    assert _ingest_request(fake.launched[-1])["push"] is True

    at.checkbox(key="launch_ingest_dry_run").check().run()
    _launch_button(at, "ingest").click().run()
    assert not at.exception
    assert len(fake.launched) == 2  # a different request: not the queued run
    assert _ingest_request(fake.launched[-1])["push"] is False


def test_ingest_mode(fake):
    at = _page("ingest").run()
    assert not [s for s in at.selectbox if s.key == "launch_ingest_mode"]
    at.selectbox(key="launch_ingest_template").set_value("dcp_template").run()
    assert not [s for s in at.selectbox if s.key == "launch_ingest_mode"]  # no modes

    at.selectbox(key="launch_ingest_template").set_value("dcp_moded").run()
    mode = at.selectbox(key="launch_ingest_mode")
    assert mode.options == ["append", "update_column"]
    assert mode.value is None  # optional: no mode runs only the steps without one
    mode.set_value("update_column").run()
    _launch_button(at, "ingest").click().run()
    assert not at.exception
    assert _ingest_request(fake.launched[-1])["mode"] == "update_column"


GRID = choices.GridVersions(
    versions=["27a", "26d", "26c", "26b"],
    archived=frozenset({"26b", "26c"}),
    default="26d",
)


def test_ingest_version_from_the_grid(fake):
    at = _page("ingest").run()
    at.selectbox(key="launch_ingest_template").set_value("dcp_gridded").run()
    assert not at.exception
    version = at.selectbox(key="launch_ingest_version_dcp_gridded")
    assert version.label == "Version (optional)"
    assert version.options == ["27a", "26d", "26c (archived)", "26b (archived)"]
    assert version.value == "26d"  # the newest not yet archived
    _launch_button(at, "ingest").click().run()
    assert not at.exception
    assert _ingest_request(fake.launched[-1])["version"] == "26d"

    at.selectbox(key="launch_ingest_version_dcp_gridded").set_value("27a").run()
    _launch_button(at, "ingest").click().run()
    assert _ingest_request(fake.launched[-1])["version"] == "27a"


def test_ingest_version_is_typed_without_a_grid(fake):
    at = _page("ingest").run()
    at.selectbox(key="launch_ingest_template").set_value("dcp_template").run()
    assert not at.exception
    assert not [s for s in at.selectbox if s.key.startswith("launch_ingest_version")]
    assert at.text_input(key="launch_ingest_version").value == ""
    _launch_button(at, "ingest").click().run()
    assert _ingest_request(fake.launched[-1])["version"] is None


def test_ingest_version_is_typed_when_the_grid_cant_be_read(fake, monkeypatch):
    def down(template):
        raise ConnectionError("the recipes store is down")

    monkeypatch.setattr(choices, "ingest_grid_versions", down)
    at = _page("ingest").run()
    at.selectbox(key="launch_ingest_template").set_value("dcp_gridded").run()
    assert not at.exception
    assert any("the recipes store is down" in c.value for c in at.caption)
    at.text_input(key="launch_ingest_version").set_value("26d").run()
    _launch_button(at, "ingest").click().run()
    assert _ingest_request(fake.launched[-1])["version"] == "26d"


def test_a_failing_choice_warns(fake, monkeypatch):
    def broken(template):
        raise ValueError("bad template")

    monkeypatch.setattr(choices, "template_modes", broken)
    at = _page("ingest").run()
    at.selectbox(key="launch_ingest_template").set_value("dcp_moded").run()
    assert not at.exception
    assert any("bad template" in w.value for w in at.warning)
    assert not [s for s in at.selectbox if s.key == "launch_ingest_mode"]
    assert not _launch_button(at, "ingest").disabled


# What each form page needs filled in to launch.
FILL = {
    "ingest": [("selectbox", "template", "dcp_template")],
    "build": [("selectbox", "product", "template")],
    "package_datasets": [
        ("selectbox", "product", "template"),
        ("selectbox", "source", "bytes"),
    ],
    "distribute": [("selectbox", "product", "template")],
}


def _filled(job: str) -> AppTest:
    at = _page(job).run()
    for kind, name, value in FILL[job]:
        getattr(at, kind)(key=f"launch_{job}_{name}").set_value(value).run()
    assert not at.exception
    return at


def test_status_text():
    assert helpers.status_text(RunStatus.queued) == "queued"
    assert helpers.status_text(RunStatus.running) == "running"
    assert helpers.status_text(RunStatus.running, "package") == "running · package"
    # the step only while running
    assert helpers.status_text(RunStatus.succeeded, "package") == "succeeded"
    assert helpers.status_text(RunStatus.failed) == "failed"
    assert helpers.status_text(RunStatus.canceled) == "canceled"


def test_runs_show_status_words_and_the_running_step(fake):
    at = _filled("build")
    _launch_button(at, "build").click().run()
    first = fake.launched[-1]
    first["status"] = RunStatus.succeeded
    at.run()
    _launch_button(at, "build").click().run()
    running = fake.launched[-1]
    running["status"] = RunStatus.running
    running["step"] = "package"
    at.run()
    assert not at.exception
    # The launch message follows the run as the backend has it now.
    assert any(
        f"Launched: build [{running['runId']}]" in s.value
        and s.value.endswith("running · package")
        for s in at.success
    )
    table = at.dataframe[0].value
    assert list(table["status"]) == ["running · package", "succeeded"]

    # Someone else sees the in-flight run as a matching one, with its step.
    other = _filled("build")
    assert any("already running · package" in i.value for i in other.info)

    # The step as the backend reports it, on every read.
    running["step"] = "plan"
    at.run()
    assert list(at.dataframe[0].value["status"])[0] == "running · plan"


@pytest.mark.parametrize("job", list(FILL))
def test_own_launch_reads_launched_not_matching(fake, job):
    at = _filled(job)
    assert not _launch_button(at, job).disabled
    _launch_button(at, job).click().run()
    assert not at.exception
    run_id = fake.launched[-1]["runId"]
    assert any(f"Launched: {job} [{run_id}]" in s.value for s in at.success)
    assert not [i for i in at.info if "already" in i.value]

    # Someone else opening the page with the same request sees the run as a matching one.
    other = _filled(job)
    assert _launch_button(other, job).disabled
    assert any(run_id in i.value and "already queued" in i.value for i in other.info)
    assert not other.success


def _promote(at: AppTest, build_id: str, summary: str) -> AppTest:
    at.button(key=f"launch_promote_build_{build_id}").click().run()
    at.text_input(key="launch_promote_summary").set_value(summary).run()
    return at.button(key="launch_promote_submit").click().run()


def _promote_buttons(at: AppTest) -> list[str]:
    prefix = "launch_promote_build_"
    return [b.key.removeprefix(prefix) for b in at.button if b.key.startswith(prefix)]


def test_promote_shows_builds_with_their_metadata(fake):
    at = _page("promote").run()
    at.selectbox(key="launch_promote_product").set_value("template").run()
    assert not at.exception
    text = " ".join(m.value for m in at.markdown)
    captions = " ".join(c.value for c in at.caption)
    # Each build: id, version, when it was built; commit, run link and config below.
    assert "`20261209T1200-2025`" in text and "version **2025**" in text
    assert "built 2026-12-09 12:00" in text
    assert "commit `0123456789`" in captions
    assert "[build run](http://dagster.test/runs/20261209T1200-2025)" in captions
    assert "`fix_pointer=False`" in captions and "`fix_pointer=True`" in captions
    # Only the build with a non-default config warns.
    warnings = [w.value for w in at.warning]
    assert len(warnings) == 1
    assert "`fix_pointer=True`" in warnings[0] and "`False`" in warnings[0]
    # A build without readable metadata is still listed (from its id), and says why.
    assert "`20261201T1200-2025`" in text
    assert "built 2026-12-01 12:00" in text
    assert "No readable build metadata" in captions
    assert "20261201T1200-2025" in _promote_buttons(at)
    # Only promote runs, collapsed: no other job's runs on this page.
    assert [e.label for e in at.expander] == ["Recent promote runs: template"]


def test_promoted_builds_show_their_draft_and_no_button(fake):
    fake.drafts = {
        ("2025", "1-first"): {"version": "2025", "build_id": "20261208T1200-2025"},
        ("2025", "2"): {"version": "2025"},  # promoted before builds were recorded
    }
    at = _page("promote").run()
    assert [t.value for t in at.title] == ["Promote to Draft"]
    at.selectbox(key="launch_promote_product").set_value("template").run()
    assert not at.exception
    buttons = _promote_buttons(at)
    assert "20261208T1200-2025" not in buttons
    assert "20261209T1200-2025" in buttons and "20261207T1200-2025" in buttons
    assert any("Promoted to `2025/1-first`" in m.value for m in at.markdown)


def _publish_buttons(at: AppTest) -> list[str]:
    prefix = "launch_publish_draft_"
    return [b.key.removeprefix(prefix) for b in at.button if b.key.startswith(prefix)]


def _seed_drafts(fake) -> None:
    fake.drafts = {
        ("25v1", "1"): {"version": "25v1", "timestamp": "2026-01-02T10:00:00"},
        ("26v1", "1-first"): {
            "version": "26v1",
            "build_id": "20261201T1200-26v1",
            "timestamp": "2026-12-01T12:00:00",
            "commit": "abcdef0123456789",
        },
        ("26v1", "2-fixes"): {
            "version": "26v1",
            "build_id": "20261205T1200-26v1",
            "timestamp": "2026-12-05T12:00:00",
        },
    }
    # 25v1/1 published (and approved); 26v1/2-fixes approved, not published yet.
    fake.published = {
        "25v1": {
            "version": "25v1",
            "draft_revision_name": "1",
            "approval": {"version": "25v1", "revision": "1"},
        }
    }
    fake.approvals = {
        ("25v1", "1"): {
            "approver": "gr",
            "time": datetime(2026, 1, 3, 9, 0),
            "link": None,
        },
        ("26v1", "2-fixes"): {
            "approver": "qa-person",
            "time": datetime(2026, 12, 6, 9, 30),
            "link": "https://github.com/x/y/issues/1",
        },
    }


def test_publish_lists_drafts_with_approval_and_published_state(fake):
    _seed_drafts(fake)
    at = _page("publish").run()
    assert any("publishes approved drafts on its own" in c.value for c in at.caption)
    at.selectbox(key="launch_publish_product").set_value("template").run()
    assert not at.exception
    # Newest first: version, then revision number.
    titles = [
        m.value for m in at.markdown if m.value.startswith("**") and " / " in m.value
    ]
    assert titles == [
        "**26v1** / **2-fixes**",
        "**26v1** / **1-first**",
        "**25v1** / **1**",
    ]
    text = " ".join(m.value for m in at.markdown)
    captions = " ".join(c.value for c in at.caption)
    assert "from build `20261205T1200-26v1`" in captions
    assert "commit `abcdef0123`" in captions
    assert (
        "Approved] by qa-person, 2026-12-06 09:30 ([QA issue](https://github.com/x/y/issues/1))"
        in text
    )
    assert text.count("Not approved") == 1  # 26v1/1-first
    # Published: no button, says what it became.
    assert "Published as `25v1`" in text
    assert _publish_buttons(at) == ["26v1_2-fixes", "26v1_1-first"]
    assert [e.label for e in at.expander] == ["Recent publish runs: template"]


def test_publish_dialog_launches_the_draft(fake):
    _seed_drafts(fake)
    at = _page("publish").run()
    at.selectbox(key="launch_publish_product").set_value("template").run()
    at.button(key="launch_publish_draft_26v1_2-fixes").click().run()
    assert not at.exception
    # Only what the card doesn't fix: is_patch.
    assert [c.key for c in at.checkbox] == ["launch_publish_dialog_is_patch"]
    at.checkbox(key="launch_publish_dialog_is_patch").check().run()
    at.button(key="launch_publish_submit").click().run()
    assert not at.exception
    request = fake.launched[-1]["request"]
    assert request == {
        "product": "template",
        "version": "26v1",
        "draft_revision_num": 2,
        "is_patch": True,
    }
    assert any(
        f"Launched: publish [{fake.launched[-1]['runId']}]" in s.value
        for s in at.success
    )


def test_published_drafts_follow_patches(fake):
    fake.published = {
        "25v1": {"version": "25v1", "draft_revision_name": "1"},
        # a patch: its approval names its draft exactly
        "25v1.1": {
            "version": "25v1.1",
            "draft_revision_name": "2",
            "approval": {"version": "25v1", "revision": "2"},
        },
        "24v3": {"version": "24v3", "draft_revision_name": "1"},  # not asked about
    }
    assert helpers.published_drafts("template", {"25v1"}) == {
        ("25v1", "1"): ["25v1"],
        ("25v1", "2"): ["25v1.1"],
    }
    assert helpers.revision_num("12-fixes") == 12
    assert helpers.revision_num("3") == 3


FAKE_CONFIG = {
    "fix_a": {
        "type": "bool",
        "default": False,
        "description": "Fix A",
        "options": None,
    },
    "fix_b": {
        "type": "bool",
        "default": False,
        "description": "Fix B",
        "options": None,
    },
    "keep_c": {
        "type": "bool",
        "default": True,
        "description": "Keep C",
        "options": None,
    },
    "limit": {"type": "int", "default": 10, "description": "A limit", "options": None},
    "ratio": {
        "type": "float",
        "default": 0.5,
        "description": "A ratio",
        "options": None,
    },
    "mode": {
        "type": "choice",
        "default": "fast",
        "description": "How",
        "options": ["fast", "slow"],
    },
}


def _config_widget(at: AppTest, key: str, kind: str):
    return getattr(at, kind)(key=f"launch_build_config_template_recipe_{key}")


def _build_request(run: dict) -> dict:
    return run["request"]


def _config_summary(at: AppTest) -> str:
    return next(m.value for m in at.markdown if m.value.startswith("**Config:**"))


def test_build_config_section(fake, monkeypatch):
    monkeypatch.setattr(
        helpers,
        "declared_config",
        lambda product, recipe_file: FAKE_CONFIG if product == "template" else {},
    )
    # Validating the request's config reads the recipe: not here.
    from dcpy.lifecycle.builds import plan

    monkeypatch.setattr(plan, "check_request_config", lambda request, *a: None)
    monkeypatch.setattr(plan, "request_config_is_custom", lambda request, *a: True)
    monkeypatch.setattr(plan, "normalize_request_config", lambda request, *a: request)

    at = _filled("build")
    # Every key, a control of its type, at its default; collapsed while nothing's changed.
    assert [e.label for e in at.expander][0] == "Config (6)"
    assert not at.expander[0].proto.expanded
    assert _config_widget(at, "fix_a", "checkbox").value is False
    assert _config_widget(at, "keep_c", "checkbox").value is True
    assert _config_widget(at, "limit", "number_input").value == 10
    assert _config_widget(at, "ratio", "number_input").value == 0.5
    assert _config_widget(at, "mode", "selectbox").value == "fast"
    assert _config_widget(at, "fix_a", "checkbox").help.startswith("Fix A")
    assert _config_summary(at) == "**Config:** All defaults"

    # Change some: marked, summarized, open; only they are sent.
    _config_widget(at, "fix_b", "checkbox").check().run()
    _config_widget(at, "fix_a", "checkbox").check().run()
    assert _config_summary(at) == "**Config:** 2 flags on: fix_a, fix_b"
    assert at.expander[0].proto.expanded
    assert "default `False`" in _config_widget(at, "fix_a", "checkbox").label
    assert _config_widget(at, "fix_a", "checkbox").label.startswith(":orange[")
    assert not _config_widget(at, "keep_c", "checkbox").label.startswith(":orange[")
    _config_widget(at, "limit", "number_input").set_value(3).run()
    _config_widget(at, "mode", "selectbox").set_value("slow").run()
    assert _config_summary(at) == (
        "**Config:** 4 non-default: fix_a, fix_b, limit=3, mode='slow'"
    )
    _launch_button(at, "build").click().run()
    assert not at.exception
    assert _build_request(fake.launched[-1])["config"] == {
        "fix_a": True,
        "fix_b": True,
        "limit": 3,
        "mode": "slow",
    }

    # Reset: every key back to its default, nothing sent.
    at.button(key="launch_build_config_reset").click().run()
    assert _config_summary(at) == "**Config:** All defaults"
    assert _config_widget(at, "fix_a", "checkbox").value is False
    assert _config_widget(at, "mode", "selectbox").value == "fast"
    fake.launched[-1]["status"] = RunStatus.succeeded
    at.run()
    _launch_button(at, "build").click().run()
    assert (
        "config" not in _build_request(fake.launched[-1])
        or not _build_request(fake.launched[-1])["config"]
    )


def test_build_without_config_shows_nothing(fake, monkeypatch):
    monkeypatch.setattr(helpers, "declared_config", lambda product, recipe_file: {})
    at = _filled("build")
    assert not [e for e in at.expander if e.label.startswith("Config")]
    assert not [m for m in at.markdown if m.value.startswith("**Config:**")]


def test_cscl_recipe_config_is_23_flags_all_off(fake):
    """The real products/cscl recipe, through dcpy's declared_config."""
    declared = helpers.declared_config("cscl", "recipe")
    assert len(declared) == 23
    assert all(d["type"] == "bool" and d["default"] is False for d in declared.values())
    assert all(d["description"] for d in declared.values())

    monkeypatch_products = pytest.MonkeyPatch()
    monkeypatch_products.setattr(choices, "product_folders", lambda: ["cscl"])
    try:
        at = _page("build").run()
        at.selectbox(key="launch_build_product").set_value("cscl").run()
        assert not at.exception
        boxes = [
            c
            for c in at.checkbox
            if c.key.startswith("launch_build_config_cscl_recipe_")
        ]
        assert len(boxes) == 23
        assert not any(c.value for c in boxes)
        assert _config_summary(at) == "**Config:** All defaults"
    finally:
        monkeypatch_products.undo()


def test_config_summary():
    assert helpers.config_summary({}) == "All defaults"
    assert helpers.config_summary({"a": True}) == "1 flag on: a"
    assert helpers.config_summary({"a": True, "n": 2}) == "2 non-default: a, n=2"
    declared = {"a": {"default": False}, "n": {"default": 1}, "f": {"default": 1.0}}
    # A value equal to its default isn't sent; types are strict (True isn't 1).
    assert helpers.config_overrides(declared, {"a": False, "n": 1, "f": 1.0}) == {}
    assert helpers.config_overrides(declared, {"a": True, "n": True}) == {
        "a": True,
        "n": True,
    }


def test_summarize_build():
    summary = helpers.summarize_build(
        "20261208T1200-26v1",
        {
            "timestamp": "2026-12-08T12:03:00",
            "version": "26v1",
            "recipe": {
                "config": RECIPE_CONFIG,
                "resolved_config": {"fix_pointer": True},
            },
        },
    )
    assert summary.version == "26v1"
    assert summary.built_at.isoformat() == "2026-12-08T12:03:00"
    assert summary.non_default_config == {"fix_pointer": (True, False)}
    # Older builds: no config; the id gives the version and time.
    old = helpers.summarize_build("20250101T0930-25v1", {})
    assert (old.version, old.built_at.isoformat()) == ("25v1", "2025-01-01T09:30:00")
    assert old.resolved_config is None and old.non_default_config == {}
    # A declared default left alone isn't flagged; an undeclared key is.
    odd = helpers.summarize_build(
        "x",
        {"recipe": {"config": RECIPE_CONFIG, "resolved_config": {"other": 1}}},
    )
    assert odd.non_default_config == {"other": (1, None)}


def test_promote_lists_builds_and_launches_from_the_dialog(fake):
    at = _page("promote").run()
    assert not at.exception
    assert not [b for b in at.button if b.key.startswith("launch_promote_build_")]

    at.selectbox(key="launch_promote_product").set_value("template").run()
    builds = _promote_buttons(at)
    assert len(builds) == 9  # all the fake has: fewer than the default 10
    assert builds == sorted(builds, reverse=True)  # newest first
    assert {
        b.label for b in at.button if b.key.startswith("launch_promote_build_")
    } == {"Promote"}
    at.number_input(key="launch_promote_n").set_value(3).run()
    builds = _promote_buttons(at)
    assert builds == ["20261209T1200-2025", "20261208T1200-2025", "20261207T1200-2025"]

    _promote(at, "20261208T1200-2025", "fixes")
    assert not at.exception
    assert len(fake.launched) == 1
    run = fake.launched[0]
    assert run["job"] == "promote"
    request = run["request"]
    assert request == {
        "product": "template",
        "build_id": "20261208T1200-2025",
        "summary": "fixes",
        "request_review": True,
    }
    # The dialog and the page both link to the run; the page's runs are promote's, collapsed.
    assert any(f"Launched: promote [{run['runId']}]" in s.value for s in at.success)
    assert [e.label for e in at.expander] == ["Recent promote runs: template"]
    assert run["runId"] in at.dataframe[0].value["run"].iloc[0]

    # The description is sent as a slug, shown beside it as it's typed.
    at.button(key="launch_promote_close").click().run()
    at.button(key="launch_promote_build_20261207T1200-2025").click().run()
    at.text_input(key="launch_promote_summary").set_value("Fixes: bad BBLs!").run()
    assert any("`fixes-bad-bbls`" in m.value for m in at.markdown)
    at.button(key="launch_promote_submit").click().run()
    assert not at.exception
    assert len(fake.launched) == 2
    request = fake.launched[-1]["request"]
    assert request["summary"] == "fixes-bad-bbls"

    # Promoting the same build again while that run is queued gives that run back.
    at.button(key="launch_promote_close").click().run()
    _promote(at, "20261208T1200-2025", "fixes")
    assert len(fake.launched) == 2
    assert any(
        f"Already queued or running: promote [{run['runId']}]" in s.value
        for s in at.success
    )


def test_promote_opens_a_qa_issue_unless_unchecked(fake):
    at = _page("promote").run()
    at.selectbox(key="launch_promote_product").set_value("template").run()
    at.button(key="launch_promote_build_20261208T1200-2025").click().run()
    box = at.checkbox(key="launch_promote_request_review")
    assert box.value is True  # checked by default
    box.uncheck().run()
    at.button(key="launch_promote_submit").click().run()
    assert not at.exception
    assert fake.launched[-1]["request"]["request_review"] is False

    # A fresh dialog starts checked again.
    at.button(key="launch_promote_close").click().run()
    at.button(key="launch_promote_build_20261207T1200-2025").click().run()
    assert at.checkbox(key="launch_promote_request_review").value is True
    at.button(key="launch_promote_submit").click().run()
    assert fake.launched[-1]["request"]["request_review"] is True


def _links(container) -> list[tuple[str, str]]:
    return [(link.proto.label, link.proto.page) for link in container.get("page_link")]


JOB_TITLES = [
    "Ingest",
    "Build",
    "Promote to Draft",
    "Publish",
    "Package",
    "Distribute",
    "Collect",
]


def _distribute_request(run: dict) -> dict:
    return run["request"]


def _destinations_shown(at: AppTest) -> list[str]:
    df = at.dataframe[0].value
    return [f"{d}.{x}" for d, x in zip(df["dataset"], df["destination"])]


def test_distribute_filters_from_metadata(fake):
    fake.published_versions = ["26v1", "25v2", "25v1"]
    at = _page("distribute").run()
    at.selectbox(key="launch_distribute_product").set_value("template").run()
    assert not at.exception
    ms = {m.key: m for m in at.multiselect}
    assert ms["launch_distribute_destination_ids"].options == ["bytes", "socrata"]
    assert ms["launch_distribute_datasets"].options == ["ds1", "ds2"]
    assert ms["launch_distribute_destination_tags"].options == ["prod"]
    assert ms["launch_distribute_destination_types"].options == ["bytes", "open_data"]

    # Version: required, the product's published versions in the publishing store, newest
    # first, the newest picked.
    version = at.selectbox(key="launch_distribute_version")
    assert version.options == ["26v1", "25v2", "25v1"]
    assert version.value == "26v1"
    assert version.label == "Version"  # no "(optional)"

    # Which destinations the filters resolve to, as they change.
    assert _destinations_shown(at) == ["ds1.bytes", "ds1.socrata", "ds2.socrata"]
    at.multiselect(key="launch_distribute_destination_types").select("open_data").run()
    assert _destinations_shown(at) == ["ds1.socrata", "ds2.socrata"]
    at.multiselect(key="launch_distribute_destination_tags").select("prod").run()
    assert _destinations_shown(at) == ["ds1.socrata"]
    at.multiselect(key="launch_distribute_datasets").select("ds2").run()
    assert not at.dataframe or "ds1" not in _destinations_shown(at)
    assert any("match no destinations" in w.value for w in at.warning)
    at.multiselect(key="launch_distribute_datasets").unselect("ds2").run()

    version.set_value("25v2").run()
    _launch_button(at, "distribute").click().run()
    assert not at.exception
    request = _distribute_request(fake.launched[-1])
    assert request["version"] == "25v2"
    assert request["destination_types"] == ["open_data"]
    assert request["destination_tags"] == ["prod"]
    assert request["datasets"] == []


def test_distribute_takes_a_typed_version_with_nothing_published(fake, typing):
    fake.published_versions = []
    at = _page("distribute").run()
    at.selectbox(key="launch_distribute_product").set_value("template").run()
    assert not at.exception
    assert not at.warning
    typed = at.text_input(key="launch_distribute_version_text")
    assert _launch_button(at, "distribute").disabled
    typed.set_value("26d").run()
    _launch_button(at, "distribute").click().run()
    assert _distribute_request(fake.launched[-1])["version"] == "26d"


def test_distribute_lists_versions_with_packages_and_takes_another(fake, typing):
    fake.published_versions = ["25v1"]
    fake.package_versions = ["26d", "25v1"]
    at = _page("distribute").run()
    at.selectbox(key="launch_distribute_product").set_value("template").run()
    version = at.selectbox(key="launch_distribute_version")
    assert version.options == ["26d", "25v1"]
    assert version.value == "26d"
    version.set_value("26e").run()
    _launch_button(at, "distribute").click().run()
    assert _distribute_request(fake.launched[-1])["version"] == "26e"


def test_distribute_version_is_typed_and_required_without_the_store(fake):
    fake.published_down = True
    at = _page("distribute").run()
    at.selectbox(key="launch_distribute_product").set_value("template").run()
    assert not at.exception
    assert any("the publishing store is down" in c.value for c in at.caption)
    typed = at.text_input(key="launch_distribute_version_text")
    assert typed.label == "Version"
    # Blank: not launchable (the page always names the version).
    assert _launch_button(at, "distribute").disabled
    assert any("Version required" in c.value for c in at.caption)
    typed.set_value("25v1").run()
    _launch_button(at, "distribute").click().run()
    assert _distribute_request(fake.launched[-1])["version"] == "25v1"


def test_routes():
    assert [r.title for r in routes.JOBS.values()] == JOB_TITLES
    assert [r.url_path for r in routes.JOBS.values()] == [
        f"lifecycle-{job}" for job in helpers.JOBS
    ]
    for r in [routes.INDEX, *routes.JOBS.values()]:
        assert r.icon.startswith(":material/")
        assert (Path(INDEX).parent / r.file).is_file()
        assert r.description
    # Streamlit's menu in the sidebar on the lifecycle pages only.
    assert routes.nav_position("lifecycle") == "sidebar"
    assert routes.nav_position("lifecycle-build") == "sidebar"
    assert routes.nav_position("") == "hidden"  # the QA app


def test_routing(fake, monkeypatch):
    positions: list[str] = []
    navigation = st.navigation

    def recording(pages, **kwargs):
        positions.append(kwargs.get("position", "sidebar"))
        return navigation(pages, **kwargs)

    monkeypatch.setattr(st, "navigation", recording)

    def menu_position() -> str:
        # The last st.navigation call in the run is the one the browser gets.
        position = positions[-1]
        positions.clear()
        return position

    at = AppTest.from_file(INDEX, default_timeout=60)
    at.query_params["page"] = "Connectors"
    at.run()
    assert not at.exception
    # The QA app at /: its sidebar picker, deep link honored, nothing of the lifecycle.
    picker = at.sidebar.selectbox[0]
    assert picker.value == "Connectors"
    assert "Launch" not in picker.options
    assert not _links(at.sidebar)
    assert menu_position() == "hidden"

    # /lifecycle: a card per job, each a link to its page with a line on what it does.
    at.switch_page("lifecycle/index.py").run()
    assert not at.exception
    assert [t.value for t in at.title] == ["Lifecycle"]
    assert _links(at.main) == [
        (f"**{r.title}**", r.url_path) for r in routes.JOBS.values()
    ]
    assert [c.value for c in at.caption] == [
        r.description for r in routes.JOBS.values()
    ]
    assert not at.sidebar.children  # the menu is Streamlit's, not drawn by the page
    assert menu_position() == "sidebar"

    # /lifecycle-<job>: that job's form, no tabs.
    for job, route in routes.JOBS.items():
        at.switch_page(route.file).run()
        assert not at.exception
        assert [t.value for t in at.title] == [route.title]
        assert not at.tabs
        assert not at.sidebar.selectbox  # not the QA app's picker
        assert menu_position() == "sidebar"


def test_page_without_a_run_backend(monkeypatch):
    monkeypatch.setattr(launch.runs, "_factory", None)
    at = _page("build").run()
    assert "No run backend is registered" in at.error[0].value


def test_page_with_a_failing_backend(monkeypatch):
    def unconfigured():
        raise launch.LaunchError("No Dagster URL: set DAGSTER_URL")

    monkeypatch.setattr(launch.runs, "_factory", unconfigured)
    at = _page("build").run()
    assert "DAGSTER_URL" in at.error[0].value


def test_package_form(fake):
    fake.published_versions = ["26v1", "25v1"]
    at = _page("package_datasets").run()
    at.selectbox(key="launch_package_datasets_product").set_value("template").run()
    assert not at.exception
    assert at.selectbox(key="launch_package_datasets_source").options == [
        "bytes",
        "socrata",
    ]
    assert at.multiselect(key="launch_package_datasets_datasets").options == [
        "ds1",
        "ds2",
    ]
    version = at.selectbox(key="launch_package_datasets_version")
    assert version.options == ["26v1", "25v1"]
    assert version.value == "26v1"
    at.selectbox(key="launch_package_datasets_source").set_value("bytes").run()
    at.multiselect(key="launch_package_datasets_datasets").select("ds1").run()
    _launch_button(at, "package_datasets").click().run()
    assert not at.exception
    request = fake.launched[-1]["request"]
    assert request == {
        "product": "template",
        "source": "bytes",
        "version": "26v1",
        "datasets": ["ds1"],
        "validate_dataset_files": False,
    }


def test_package_with_no_published_versions_takes_a_typed_version(fake):
    fake.published_versions = []
    at = _page("package_datasets").run()
    at.selectbox(key="launch_package_datasets_product").set_value("template").run()
    at.selectbox(key="launch_package_datasets_source").set_value("bytes").run()
    assert not at.exception
    assert not at.warning
    assert _launch_button(at, "package_datasets").disabled
    at.text_input(key="launch_package_datasets_version_text").set_value("26d").run()
    _launch_button(at, "package_datasets").click().run()
    assert fake.launched[-1]["request"]["version"] == "26d"
    assert fake.launched[-1]["request"]["source"] == "bytes"


PRODUCT_GRID = choices.GridVersions(
    versions=["26v4", "26v3.1", "26v3", "26v2.2"],
    archived=frozenset({"26v2.2", "26v3"}),
    default="26v3.1",
    done_label="published",
)


@pytest.fixture
def typing(monkeypatch):
    """Lets AppTest type a value into a selectbox that takes new ones (accept_new_options), as
    the browser sends it: its text, rather than one of the listed options."""
    plain = Selectbox._widget_state

    def state(self):
        if self.value is not None and str(self.value) not in self.options:
            ws = WidgetState()
            ws.id = self.id
            ws.string_value = str(self.value)
            return ws
        return plain.fget(self)

    monkeypatch.setattr(Selectbox, "_widget_state", property(state))


def test_build_version_from_the_product_grid(fake):
    fake.product_grid = PRODUCT_GRID
    at = _page("build").run()
    at.selectbox(key="launch_build_product").set_value("template").run()
    assert not at.exception
    version = at.selectbox(key="launch_build_version_template")
    assert version.options == [
        "26v4",
        "26v3.1",
        "26v3 (published)",
        "26v2.2 (published)",
    ]
    assert version.value == "26v3.1"  # the next after the newest published
    assert "type another" in version.help
    _launch_button(at, "build").click().run()
    assert not at.exception
    assert fake.launched[-1]["request"]["version"] == "26v3.1"

    at.selectbox(key="launch_build_version_template").set_value("26v4").run()
    _launch_button(at, "build").click().run()
    assert fake.launched[-1]["request"]["version"] == "26v4"


def test_build_version_typed_patch(fake, typing):
    fake.product_grid = PRODUCT_GRID
    at = _page("build").run()
    at.selectbox(key="launch_build_product").set_value("template").run()
    at.selectbox(key="launch_build_version_template").set_value("26v3.1.1").run()
    assert not at.exception
    assert not at.error
    assert at.selectbox(key="launch_build_version_template").value == "26v3.1.1"
    _launch_button(at, "build").click().run()
    assert not at.exception
    assert fake.launched[-1]["request"]["version"] == "26v3.1.1"


def test_build_version_typed_outside_the_scheme(fake, typing):
    fake.product_grid = PRODUCT_GRID
    at = _page("build").run()
    at.selectbox(key="launch_build_product").set_value("template").run()
    at.selectbox(key="launch_build_version_template").set_value("2026-01").run()
    assert not at.exception
    assert any("isn't a major_minor version" in e.value for e in at.error)
    assert _launch_button(at, "build").disabled


def test_build_version_typed_without_a_grid(fake):
    at = _page("build").run()
    at.selectbox(key="launch_build_product").set_value("template").run()
    assert not at.exception
    assert not [s for s in at.selectbox if s.key.startswith("launch_build_version")]
    version = at.text_input(key="launch_build_version")
    assert version.value == ""
    version.set_value("26v3.0.1").run()
    _launch_button(at, "build").click().run()
    assert fake.launched[-1]["request"]["version"] == "26v3.0.1"

    at.text_input(key="launch_build_version").set_value("v3").run()
    assert any("isn't a major_minor version" in e.value for e in at.error)
    assert _launch_button(at, "build").disabled


def test_build_from_an_earlier_build(fake):
    fake.product_grid = PRODUCT_GRID
    at = _page("build").run()
    at.selectbox(key="launch_build_product").set_value("template").run()
    pick = at.selectbox(key="launch_build_from_build_template")
    assert pick.value is None  # a plain build unless one is picked
    assert pick.options[:2] == ["20261209T1200-2025", "20261208T1200-2025"]

    pick.set_value("20261205T1200-2025").run()
    assert not at.exception
    assert not at.error
    # the version is the build's, shown, not asked; no config: it's the build's too
    version = at.text_input(key="launch_build_version_template_from_20261205T1200-2025")
    assert (version.value, version.disabled) == ("2025", True)
    assert not [e for e in at.expander if e.label.startswith("Config")]
    assert any("Built from 20261205T1200-2025" in c.value for c in at.caption)
    _launch_button(at, "build").click().run()
    assert not at.exception
    request = fake.launched[-1]["request"]
    assert (request["from_build"], request["version"]) == ("20261205T1200-2025", "2025")


def test_from_build_fields():
    fields = helpers.form_fields("build", options=_no_choices)
    shown = {f.name: f for f in helpers.from_build_fields(fields, "20261205T1200-24Q3")}
    assert (shown["version"].kind, shown["version"].default) == ("text", "24Q3")
    assert shown["version"].disabled
    assert helpers.request_values(list(shown.values()), {"version": "24Q3"}) == {}


def test_build_version_blank_without_a_grid(fake):
    at = _page("build").run()
    at.selectbox(key="launch_build_product").set_value("template").run()
    assert at.text_input(key="launch_build_version").value == ""
    _launch_button(at, "build").click().run()
    assert fake.launched[-1]["request"]["version"] is None  # the recipe's


def test_ingest_version_typed_onto_the_grid(fake, typing):
    at = _page("ingest").run()
    at.selectbox(key="launch_ingest_template").set_value("dcp_gridded").run()
    at.selectbox(key="launch_ingest_version_dcp_gridded").set_value("26d.1").run()
    assert not at.exception
    _launch_button(at, "ingest").click().run()
    assert _ingest_request(fake.launched[-1])["version"] == "26d.1"


def test_collect_version_is_typed(fake, monkeypatch):
    monkeypatch.setattr(choices, "collected_products", lambda: ["template"])
    at = _page("collect").run()
    at.selectbox(key="launch_collect_product").set_value("template").run()
    assert not at.exception
    version = at.text_input(key="launch_collect_version")
    assert version.value == ""
    version.set_value("26v2").run()
    _launch_button(at, "collect").click().run()
    assert fake.launched[-1]["request"]["version"] == "26v2"


def test_distribute_version_defaults_to_the_newest_published(fake):
    fake.published_versions = ["26v1", "25v2", "25v1"]
    at = _page("distribute").run()
    at.selectbox(key="launch_distribute_product").set_value("template").run()
    assert not at.exception
    assert at.selectbox(key="launch_distribute_version").value == "26v1"

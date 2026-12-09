"""The GitHub issue-label approval source, against canned API responses."""

from datetime import datetime, timezone

import pytest

from dcpy.gde.connectors import github_approvals
from dcpy.gde.connectors.github_approvals import GitHubIssueApprovals
from dcpy.lifecycle.approvals import ReviewRequest

ISSUES = [
    {
        "number": 2916,
        "title": "db-pluto 26v3 QA Draft 4",
        "html_url": "https://github.com/NYCPlanning/data-engineering/issues/2916",
    },
    {
        "number": 3079,
        "title": "db-facilities 27v1 QA Draft 2-acs-and-priority",
        "html_url": "https://github.com/NYCPlanning/data-engineering/issues/3079",
    },
    # not a QA draft
    {"number": 3086, "title": "Scheduled Action Failure - Nightly QA"},
    # a pull request with the labels
    {"number": 3100, "title": "template 24Q3 QA Draft 1", "pull_request": {}},
]
EVENTS = {
    2916: [
        {"event": "labeled", "label": {"name": "QA"}, "actor": {"login": "bot"}},
        {
            "event": "labeled",
            "label": {"name": "approved"},
            "actor": {"login": "gis-person"},
            "created_at": "2026-11-16T20:27:58Z",
        },
    ],
    # labeled, then the label removed and added again: the first time counts
    3079: [
        {
            "event": "labeled",
            "label": {"name": "approved"},
            "actor": {"login": "first"},
            "created_at": "2026-12-01T10:00:00Z",
        },
        {"event": "unlabeled", "label": {"name": "approved"}},
        {
            "event": "labeled",
            "label": {"name": "approved"},
            "actor": {"login": "second"},
            "created_at": "2026-12-02T10:00:00Z",
        },
    ],
}


class _Response:
    def __init__(self, body, links=None):
        self._body = body
        self.links = links or {}

    def raise_for_status(self):
        pass

    def json(self):
        return self._body


@pytest.fixture
def api(monkeypatch):
    calls: list[tuple[str, dict]] = []

    def get(self, url, params=None, timeout=None):
        calls.append((url, dict(params or {})))
        if url.endswith("/issues"):
            # two pages
            return _Response(ISSUES[:2], {"next": {"url": url + "?page=2"}})
        if url.endswith("/issues?page=2"):
            return _Response(ISSUES[2:])
        number = int(url.split("/")[-2])
        return _Response(EVENTS.get(number, []))

    monkeypatch.setattr("requests.Session.get", get)
    monkeypatch.setenv("GHP_TOKEN", "token")
    return calls


def test_parse_title():
    assert github_approvals.parse_title("db-pluto 26v3 QA Draft 3-condo-units") == (
        "pluto",
        "26v3",
        "3-condo-units",
    )
    assert github_approvals.parse_title("db-ceqr 2026-11-02 QA Draft 1") == (
        "ceqr",
        "2026-11-02",
        "1",
    )
    assert github_approvals.parse_title("template 24Q3 QA Draft 1") == (
        "template",
        "24Q3",
        "1",
    )
    assert github_approvals.parse_title("QA app: slow loading") is None


def test_approvals(api):
    source = GitHubIssueApprovals(conn_type="approvals", label="approved")
    found = source.approvals()
    assert [(a.product, a.version, a.revision, a.approver) for a in found] == [
        ("pluto", "26v3", "4", "gis-person"),
        ("facilities", "27v1", "2-acs-and-priority", "first"),
    ]
    assert found[0].time == datetime(2026, 11, 16, 20, 27, 58, tzinfo=timezone.utc)
    assert found[0].link == ISSUES[0]["html_url"]
    assert api[0][1]["labels"] == "QA,approved"
    assert api[0][1]["state"] == "all"


def test_approvals_for_one_product_and_cached_events(api):
    source = GitHubIssueApprovals(conn_type="approvals", label="approved")
    assert [a.product for a in source.approvals("pluto")] == ["pluto"]
    events_calls = sum(1 for url, _ in api if url.endswith("/events"))
    source.approvals("pluto")
    assert sum(1 for url, _ in api if url.endswith("/events")) == events_calls


def test_token_is_needed_only_to_list(monkeypatch):
    monkeypatch.delenv("GHP_TOKEN", raising=False)
    source = GitHubIssueApprovals(conn_type="approvals", label="approved")
    with pytest.raises(RuntimeError, match="GHP_TOKEN"):
        source.approvals()


def test_registered_by_setup_with_the_approved_label(monkeypatch):
    from dcpy.lifecycle import approvals, connector_registry

    monkeypatch.delenv("DCPY_APPROVALS_CONNECTOR", raising=False)
    monkeypatch.delenv("GDE_APPROVAL_LABEL", raising=False)
    connector_registry.reload()
    source = approvals.source()
    assert isinstance(source, GitHubIssueApprovals)
    assert source.label == "approved"
    monkeypatch.setenv("GDE_APPROVAL_LABEL", "gis-approved")
    connector_registry.reload()
    assert approvals.source().label == "gis-approved"


### review requests: dispatching the QA issue workflow
REVIEW = ReviewRequest(
    product="pluto",
    version="26v4",
    revision="2-fixes",
    location="edm-publishing/pluto/26v4/draft/2-fixes/",
    build_id="20261205T1432-26v4",
    link="https://dagster.example/runs/abc",
)
QA_ISSUES = [
    {"number": 2916, "title": "db-pluto 26v3 QA Draft 4", "html_url": "u/2916"},
    {"number": 3109, "title": "db-facilities 27v1 QA Draft 3-x", "html_url": "u/3109"},
]
DATA_UPDATE_ISSUES = [
    {"number": 2709, "title": "PLUTO 26v4"},
    {"number": 2800, "title": "PLUTO 26v4.1"},  # a patch, not 26v4
    {"number": 2801, "title": "PLUTO 26v4 follow-up", "pull_request": {}},
]


class _Posted:
    def __init__(self, status: int = 204, text: str = ""):
        self.status_code = status
        self.ok = status < 400
        self.text = text


@pytest.fixture
def github(monkeypatch):
    """Canned issue listings; every GET and POST recorded."""
    state: dict = {
        "qa": list(QA_ISSUES),
        "data_update": list(DATA_UPDATE_ISSUES),
        "gets": [],
        "posts": [],
        "post_status": 204,
    }

    def get(self, url, params=None, timeout=None):
        state["gets"].append((url, dict(params or {})))
        labels = (params or {}).get("labels", "")
        if labels.startswith("data update"):
            return _Response(state["data_update"])
        return _Response(state["qa"])

    def post(self, url, json=None, timeout=None):
        state["posts"].append((url, json))
        return _Posted(state["post_status"], "Resource not accessible")

    monkeypatch.setattr("requests.Session.get", get)
    monkeypatch.setattr("requests.Session.post", post)
    monkeypatch.setenv("GHP_TOKEN", "token")
    return state


def _source(**kwargs) -> GitHubIssueApprovals:
    return GitHubIssueApprovals(conn_type="approvals", label="approved", **kwargs)


def test_request_review_dispatches_the_qa_issue_workflow(github):
    where = _source().request_review(REVIEW)
    [(url, body)] = github["posts"]
    assert url == (
        "https://api.github.com/repos/NYCPlanning/data-engineering/actions/workflows/"
        "create_qa_issue.yml/dispatches"
    )
    assert body == {
        "ref": "main",
        "inputs": {
            "product": "pluto",
            "version": "26v4",
            "draft": "2-fixes",
            "draft_path": "edm-publishing/pluto/26v4/draft/2-fixes/",
            "promote_url": "https://dagster.example/runs/abc",
            # the one open data update issue with 26v4 in its title
            "data_update_issue": "2709",
        },
    }
    assert where and where.endswith("/actions/workflows/create_qa_issue.yml")
    # found the data update issue by its labels, open ones only
    data_update = [p for _, p in github["gets"] if "data update" in p["labels"]]
    assert data_update == [
        {"labels": "data update,db-pluto", "state": "open", "per_page": 100}
    ]


def test_the_issue_title_matches_what_approvals_parse():
    title = github_approvals.qa_title("pluto", "26v4", "2-fixes")
    assert title == "pluto 26v4 QA Draft 2-fixes"
    assert github_approvals.parse_title(title) == ("pluto", "26v4", "2-fixes")


def test_request_review_is_idempotent(github):
    # the draft's QA issue exists, under the old publishing name: nothing dispatched
    github["qa"].append(
        {
            "number": 3200,
            "title": "db-pluto 26v4 QA Draft 2-fixes",
            "html_url": "u/3200",
        }
    )
    assert _source().request_review(REVIEW) == "u/3200"
    assert github["posts"] == []
    qa = [p for _, p in github["gets"] if p["labels"] == "QA"]
    assert qa == [{"labels": "QA", "state": "all", "per_page": 100}]


def test_ambiguous_or_missing_data_update_issue_isnt_linked(github):
    github["data_update"].append({"number": 2710, "title": "26v4 PLUTO again"})
    _source().request_review(REVIEW)
    assert github["posts"][0][1]["inputs"]["data_update_issue"] == ""
    github["data_update"] = []
    github["posts"].clear()
    _source().request_review(REVIEW)
    assert github["posts"][0][1]["inputs"]["data_update_issue"] == ""


def test_product_labels_that_arent_db_product(github):
    gft = REVIEW.model_copy(update={"product": "green_fast_track", "version": "26v3"})
    github["data_update"] = [{"number": 1897, "title": "GFT 26v3"}]
    _source().request_review(gft)
    assert github["gets"][-1][1]["labels"] == "data update,db-gft"
    assert github["posts"][0][1]["inputs"]["data_update_issue"] == "1897"


def test_no_link_or_ref_given(github):
    _source(workflow_ref="ar-cutover").request_review(
        REVIEW.model_copy(update={"link": None})
    )
    body = github["posts"][0][1]
    assert body["ref"] == "ar-cutover"
    assert body["inputs"]["promote_url"] == ""  # the workflow links its own run


def test_a_refused_dispatch_raises(github):
    github["post_status"] = 403
    with pytest.raises(RuntimeError, match="403.*Resource not accessible"):
        _source().request_review(REVIEW)


def test_review_requests_need_the_token(monkeypatch):
    monkeypatch.delenv("GHP_TOKEN", raising=False)
    source = _source()
    with pytest.raises(RuntimeError, match="GHP_TOKEN isn't set: requesting"):
        source.check_review_requests()
    with pytest.raises(RuntimeError, match="GHP_TOKEN"):
        source.request_review(REVIEW)
    monkeypatch.setenv("GHP_TOKEN", "token")
    source.check_review_requests()


def test_has_version():
    assert github_approvals.has_version("PLUTO 26v4", "26v4")
    assert github_approvals.has_version("26v4 COLP Update", "26v4")
    assert not github_approvals.has_version("PLUTO 26v4.1", "26v4")
    assert not github_approvals.has_version("PLUTO 26v41", "26v4")
    assert github_approvals.has_version("COLP 2026-12", "2026-12")


def test_setup_registers_the_workflow_ref(monkeypatch):
    from dcpy.lifecycle import approvals, connector_registry

    monkeypatch.delenv("DCPY_APPROVALS_CONNECTOR", raising=False)
    monkeypatch.delenv("GDE_QA_ISSUE_WORKFLOW_REF", raising=False)
    connector_registry.reload()
    assert approvals.source().workflow_ref == "main"
    monkeypatch.setenv("GDE_QA_ISSUE_WORKFLOW_REF", "ar-cutover")
    connector_registry.reload()
    assert approvals.source().workflow_ref == "ar-cutover"


def test_the_workflows_issue_template_makes_the_same_title():
    from pathlib import Path

    repo = Path(__file__).parents[4]
    template = (repo / ".github/ISSUE_TEMPLATE/product_qa.md").read_text()
    assert (
        'title: "{{ env.PRODUCT }} {{ env.VERSION }} QA Draft {{ env.DRAFT }}"'
        in template
    )
    workflow = (repo / ".github/workflows/create_qa_issue.yml").read_text()
    assert "filename: .github/ISSUE_TEMPLATE/product_qa.md" in workflow
    for name in ["product", "version", "draft", "draft_path", "promote_url"]:
        assert f"      {name}:\n" in workflow
    assert "      data_update_issue:\n" in workflow

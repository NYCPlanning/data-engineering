"""The GitHub issue-label approval source, against canned API responses."""

from datetime import datetime, timezone

import pytest

from dcpy.gde.connectors import github_approvals
from dcpy.gde.connectors.github_approvals import GitHubIssueApprovals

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


def test_registered_by_setup_and_needs_a_label(monkeypatch):
    from dcpy.connectors.registry import ConnectorConfigError
    from dcpy.lifecycle import approvals, connector_registry

    monkeypatch.delenv("DCPY_APPROVALS_CONNECTOR", raising=False)
    monkeypatch.delenv("GDE_APPROVAL_LABEL", raising=False)
    connector_registry.reload()
    with pytest.raises(ConnectorConfigError, match="GDE_APPROVAL_LABEL"):
        approvals.source()
    monkeypatch.setenv("GDE_APPROVAL_LABEL", "approved")
    connector_registry.reload()
    source = approvals.source()
    assert isinstance(source, GitHubIssueApprovals)
    assert source.label == "approved"

"""Approvals from GitHub issues: a draft is approved when its QA issue gets the approval label,
`approved` as dcpy.gde.setup() registers it (GDE_APPROVAL_LABEL overrides it).

Promoting a build to a draft opens a QA issue (.github/ISSUE_TEMPLATE/product_qa.md) titled
`<product> <version> QA Draft <revision>`, labeled `QA`. Adding `label` to it approves that draft
revision: the approver is whoever added the label, the time when, the link the issue's. Products
go by their old publishing names in older titles (`db-pluto`); those map to product names.

A review request for a new draft (promote's `request_review`) dispatches the Create QA Issue
workflow (.github/workflows/create_qa_issue.yml), which opens that issue the way
promote_to_draft.yml did, and makes it a sub-issue of the product's open data update issue when
there's exactly one for the version (labeled `data update` and the product's `db-*` label, the
version in its title). No second request is made for a revision that has its QA issue already,
and the workflow checks again before it opens one.

The token (GHP_TOKEN, as for dcpy.utils.git.github) is read when it's used, so the connector
builds without one. Requesting a review needs it to dispatch workflows (actions: write)."""

import os
import re
from datetime import datetime
from typing import ClassVar

import requests
from pydantic import PrivateAttr

from dcpy.lifecycle import products
from dcpy.lifecycle.approvals import Approval, ApprovalSource, ReviewRequest
from dcpy.lifecycle.stores.models import DIGITALOCEAN_PRODUCT_PREFIXES
from dcpy.utils.logging import logger

API = "https://api.github.com"
TITLE = re.compile(r"^(?P<product>\S+) (?P<version>\S+) QA Draft (?P<revision>\S+)$")
TIMEOUT_SECONDS = 30


def qa_title(product: str, version: str, revision: str) -> str:
    """A draft revision's QA issue title (product_qa.md's)."""
    return f"{product} {version} QA Draft {revision}"


def has_version(title: str, version: str) -> bool:
    """Whether `version` is a word of `title`: 26v4 is in `PLUTO 26v4`, not in `PLUTO 26v4.1`."""
    return re.search(rf"(?<![\w.]){re.escape(version)}(?![\w.])", title) is not None


def product_from_title(name: str) -> str:
    """A title's product: today's name, or the old publishing name (db-pluto) mapped to it."""
    return DIGITALOCEAN_PRODUCT_PREFIXES.get(name) or products.product_name(name)


def parse_title(title: str) -> tuple[str, str, str] | None:
    """(product, version, revision) from a QA issue's title, or None for any other title."""
    match = TITLE.match(title.strip())
    if not match:
        return None
    return product_from_title(match["product"]), match["version"], match["revision"]


class GitHubIssueApprovals(ApprovalSource):
    conn_type: str
    repo: str = "NYCPlanning/data-engineering"
    label: str  # the label that approves a draft
    qa_label: str = "QA"
    token_env_var: str = "GHP_TOKEN"
    # review requests: the workflow dispatched, at `workflow_ref`
    qa_issue_workflow: str = "create_qa_issue.yml"
    workflow_ref: str = "main"
    data_update_label: str = "data update"
    # a product's label on its issues, when it isn't db-<product> (.github/issue_metadata.yml)
    product_labels: dict[str, str] = {"green_fast_track": "db-gft"}

    CHECK_URLS: ClassVar[tuple[str, ...]] = (API,)

    # issue number -> who labeled it and when: an approval doesn't change once given
    _labeled_cache: dict[int, tuple[str, datetime]] = PrivateAttr(default_factory=dict)

    def _session(
        self, why: str = "listing approvals reads GitHub issues"
    ) -> requests.Session:
        token = os.environ.get(self.token_env_var)
        if not token:
            raise RuntimeError(f"{self.token_env_var} isn't set: {why}")
        session = requests.Session()
        session.headers.update(
            {
                "Authorization": f"Bearer {token}",
                "Accept": "application/vnd.github+json",
            }
        )
        return session

    def _get_all(self, session: requests.Session, url: str, params: dict) -> list[dict]:
        items: list[dict] = []
        next_url: str | None = url
        while next_url:
            response = session.get(next_url, params=params, timeout=TIMEOUT_SECONDS)
            response.raise_for_status()
            items += response.json()
            next_url = response.links.get("next", {}).get("url")
            params = {}  # the next link carries them
        return items

    def _labeled(
        self, session: requests.Session, number: int
    ) -> tuple[str, datetime] | None:
        """Who added the approval label to an issue and when (the first time)."""
        if number in self._labeled_cache:
            return self._labeled_cache[number]
        events = self._get_all(
            session,
            f"{API}/repos/{self.repo}/issues/{number}/events",
            {"per_page": 100},
        )
        for event in events:
            if event.get("event") == "labeled" and (
                event.get("label", {}).get("name") == self.label
            ):
                labeled = (
                    (event.get("actor") or {}).get("login", "unknown"),
                    datetime.fromisoformat(event["created_at"].replace("Z", "+00:00")),
                )
                self._labeled_cache[number] = labeled
                return labeled
        return None

    def approvals(self, product: str | None = None) -> list[Approval]:
        session = self._session()
        issues = self._get_all(
            session,
            f"{API}/repos/{self.repo}/issues",
            {
                "labels": f"{self.qa_label},{self.label}",
                "state": "all",
                "per_page": 100,
            },
        )
        found = []
        for issue in issues:
            if "pull_request" in issue:
                continue
            parsed = parse_title(issue.get("title", ""))
            if not parsed or (product and parsed[0] != product):
                continue
            labeled = self._labeled(session, issue["number"])
            if not labeled:
                continue
            found.append(
                Approval(
                    product=parsed[0],
                    version=parsed[1],
                    revision=parsed[2],
                    approver=labeled[0],
                    time=labeled[1],
                    link=issue.get("html_url"),
                )
            )
        return found

    ### review requests
    def check_review_requests(self) -> None:
        self._session(_REVIEW_WHY)

    def product_label(self, product: str) -> str:
        return self.product_labels.get(product, f"db-{product}")

    def qa_issue(
        self, session: requests.Session, product: str, version: str, revision: str
    ) -> dict | None:
        """The QA issue of a draft revision, under today's or the old publishing name."""
        for issue in self._get_all(
            session,
            f"{API}/repos/{self.repo}/issues",
            {"labels": self.qa_label, "state": "all", "per_page": 100},
        ):
            if "pull_request" in issue:
                continue
            if parse_title(issue.get("title", "")) == (product, version, revision):
                return issue
        return None

    def data_update_issue(
        self, session: requests.Session, product: str, version: str
    ) -> int | None:
        """The product's open data update issue for `version`, when there's exactly one."""
        issues = [
            i
            for i in self._get_all(
                session,
                f"{API}/repos/{self.repo}/issues",
                {
                    "labels": f"{self.data_update_label},{self.product_label(product)}",
                    "state": "open",
                    "per_page": 100,
                },
            )
            if "pull_request" not in i and has_version(i.get("title", ""), version)
        ]
        if len(issues) == 1:
            return issues[0]["number"]
        found = ", ".join(f"#{i['number']}" for i in issues) or "none"
        logger.warning(
            f"Not linking the QA issue to a data update issue: want exactly one open issue "
            f"labeled {self.data_update_label!r} and {self.product_label(product)!r} with "
            f"{version} in its title, found {found}"
        )
        return None

    def request_review(self, request: ReviewRequest) -> str | None:
        """Dispatch the QA issue workflow for the draft, unless its issue exists. Returns the
        issue's link, or the workflow's runs. Raises when GitHub refuses."""
        session = self._session(_REVIEW_WHY)
        existing = self.qa_issue(
            session, request.product, request.version, request.revision
        )
        if existing:
            logger.info(
                f"{request.product} {request.draft} has its QA issue already: "
                f"{existing.get('html_url')}"
            )
            return existing.get("html_url")
        parent = self.data_update_issue(session, request.product, request.version)
        inputs = {
            "product": request.product,
            "version": request.version,
            "draft": request.revision,
            "draft_path": request.location,
            "promote_url": request.link or "",
            "data_update_issue": str(parent) if parent else "",
        }
        response = session.post(
            f"{API}/repos/{self.repo}/actions/workflows/{self.qa_issue_workflow}/dispatches",
            json={"ref": self.workflow_ref, "inputs": inputs},
            timeout=TIMEOUT_SECONDS,
        )
        if not response.ok:
            raise RuntimeError(
                f"Dispatching {self.qa_issue_workflow} failed ({response.status_code}): "
                f"{response.text}"
            )
        runs = (
            f"https://github.com/{self.repo}/actions/workflows/{self.qa_issue_workflow}"
        )
        logger.info(
            f"Dispatched {self.qa_issue_workflow} for {request.product} {request.draft} "
            f"({qa_title(request.product, request.version, request.revision)}): {runs}"
        )
        return runs


_REVIEW_WHY = "requesting a draft's review dispatches its QA issue workflow on GitHub"

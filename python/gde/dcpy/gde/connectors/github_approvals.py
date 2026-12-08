"""Approvals from GitHub issues: a draft is approved when its QA issue gets the approval label,
`approved` as dcpy.gde.setup() registers it (GDE_APPROVAL_LABEL overrides it).

Promoting a build to a draft opens a QA issue (.github/ISSUE_TEMPLATE/product_qa.md) titled
`<product> <version> QA Draft <revision>`, labeled `QA`. Adding `label` to it approves that draft
revision: the approver is whoever added the label, the time when, the link the issue's. Products
go by their old publishing names in older titles (`db-pluto`); those map to product names.

The token (GHP_TOKEN, as for dcpy.utils.git.github) is read when approvals are listed, so the
connector builds without one."""

import os
import re
from datetime import datetime
from typing import ClassVar

import requests
from pydantic import PrivateAttr

from dcpy.lifecycle import products
from dcpy.lifecycle.approvals import Approval, ApprovalSource
from dcpy.lifecycle.stores.models import DIGITALOCEAN_PRODUCT_PREFIXES

API = "https://api.github.com"
TITLE = re.compile(r"^(?P<product>\S+) (?P<version>\S+) QA Draft (?P<revision>\S+)$")
TIMEOUT_SECONDS = 30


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

    CHECK_URLS: ClassVar[tuple[str, ...]] = (API,)

    # issue number -> who labeled it and when: an approval doesn't change once given
    _labeled_cache: dict[int, tuple[str, datetime]] = PrivateAttr(default_factory=dict)

    def _session(self) -> requests.Session:
        token = os.environ.get(self.token_env_var)
        if not token:
            raise RuntimeError(
                f"{self.token_env_var} isn't set: listing approvals reads GitHub issues"
            )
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

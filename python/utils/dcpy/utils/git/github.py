from __future__ import annotations

import os
import shutil
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List

import requests
from dateutil.parser import parse as datetime_parse

ORG = "NYCPlanning"
BASE_URL = f"https://api.github.com/repos/{ORG}"


def get_headers() -> dict[str, str]:
    """Auth headers, built at request time so importing this module needs no token."""
    token = os.environ.get("GHP_TOKEN")
    if not token:
        raise RuntimeError(
            "GHP_TOKEN is not set. It is required for GitHub API calls - "
            "see apps/qa/README.md."
        )
    return {"Authorization": f"Bearer {token}"}


def _check_auth(response: requests.Response) -> None:
    """Raise a pointed error for the one failure mode that isn't about the request
    itself: GHP_TOKEN missing, expired, or missing the 'repo'/'workflow' scopes this
    needs. See apps/qa/README.md for how it's meant to be configured locally."""
    if response.status_code == 401:
        raise Exception(
            "GitHub API returned 401 Unauthorized. GHP_TOKEN is unset, empty, expired, "
            "or lacks the 'repo' and 'workflow' scopes needed here - see apps/qa/README.md."
        )


@dataclass(frozen=True)
class WorkflowRun:
    name: str
    status: str
    conclusion: str
    timestamp: datetime
    url: str

    @classmethod
    def parse_from_github(cls, workflow: dict) -> WorkflowRun:
        """parses json from GitHub into typed class with just what we're interested in"""
        return WorkflowRun(
            name=workflow["name"],
            status=workflow["status"],
            conclusion=workflow["conclusion"],
            timestamp=datetime_parse(workflow["updated_at"], fuzzy=True),
            url=workflow["html_url"],
        )

    @property
    def is_running(self) -> bool:
        return self.status in ["queued", "in_progress"]


def clone_repo(repo: str, output_directory: Path, *, branch: str | None = None) -> Path:
    output_path = output_directory / repo
    if not branch:
        branch = get_default_branch(repo)
    url = f"https://github.com/NYCPlanning/{repo}"
    if output_path.exists():
        shutil.rmtree(output_path)
    # GitPython runs `git version` when imported; importing it here keeps every caller
    # of the API helpers below from depending on a working local git executable
    from git import Repo

    Repo.clone_from(url, output_path)
    return output_path


def get_default_branch(repo: str) -> str:
    url = f"https://api.github.com/repos/nycplanning/{repo}"
    response = requests.get(url, headers=get_headers())
    response.raise_for_status()
    return response.json()["default_branch"]


def get_branches(repo: str, branches_blacklist: List[str] | None = None):
    url = f"https://api.github.com/repos/nycplanning/{repo}/branches?per_page=100"
    response = requests.get(url, headers=get_headers())
    response.raise_for_status()
    all_branches = [branch_info["name"] for branch_info in response.json()]
    if branches_blacklist is None:
        branches_blacklist = []
    return [b for b in all_branches if b not in branches_blacklist]


def list_all_branches(repo: str) -> list[str]:
    """Every branch of the repo, across all pages (get_branches reads only the first 100)."""
    names: list[str] = []
    page = 1
    while True:
        response = requests.get(
            f"{BASE_URL}/{repo}/branches",
            params={"per_page": 100, "page": page},
            headers=get_headers(),
            timeout=30,
        )
        _check_auth(response)
        response.raise_for_status()
        batch = [branch_info["name"] for branch_info in response.json()]
        names += batch
        if len(batch) < 100:
            return names
        page += 1


def get_pull_requests(repo: str) -> list[str]:
    url = (
        f"https://api.github.com/repos/nycplanning/{repo}/pulls?state=open&per_page=100"
    )
    response = requests.get(url, headers=get_headers())
    response.raise_for_status()
    return [str(pr_info["number"]) for pr_info in response.json()]


def get_workflow(repo: str, name: str):
    url = f"{BASE_URL}/{repo}/actions/workflows/{name}"
    r = requests.get(url, headers=get_headers())
    r.raise_for_status()
    return r.json()


def _get_workflow_runs_helper(
    url: str, params: Dict[str, Any] | None = None
) -> list[dict]:
    response = requests.get(url, headers=get_headers(), params=params)
    _check_auth(response)
    body = response.json()
    if "workflow_runs" in body:
        return body["workflow_runs"]
    else:
        raise Exception(
            f"Error retreiving workflow runs from Github. If error persists, contact Data Engineering. Github API response: {body}"
        )


def get_workflow_runs(
    repo: str,
    workflow_name: str | None = None,
    items_per_page: int = 100,
    total_items: int = 100,
    page_start: int = 0,
) -> list[WorkflowRun]:
    if items_per_page > 100:
        raise ValueError("github api does not support greater than 100 items per page")
    if workflow_name:
        url = f"{BASE_URL}/{repo}/actions/workflows/{workflow_name}/runs"
    else:
        url = f"{BASE_URL}/{repo}/actions/runs"
    workflows: List[Dict] = []
    page = page_start
    res: List[Dict] = []
    while (
        (total_items is None)
        or (total_items is not None and len(workflows) < total_items)
    ) and (page == page_start or len(res) != 0):
        page += 1
        res = _get_workflow_runs_helper(
            url, params={"per_page": items_per_page, "page": page}
        )
        workflows += res
        if total_items is not None and len(workflows) < total_items:
            workflows = workflows[:total_items]
    return [WorkflowRun.parse_from_github(workflow) for workflow in workflows]


def dispatch_workflow(
    repo: str, workflow_name: str, branch: str = "main", **inputs
) -> None:
    params = {"ref": branch, "inputs": inputs}
    url = f"{BASE_URL}/{repo}/actions/workflows/{workflow_name}/dispatches"
    response = requests.post(url, headers=get_headers(), json=params)
    _check_auth(response)
    if response.status_code != 204:
        print(response.content)
        raise Exception(
            f"Dispatch workflow failed with status code {response.status_code}"
        )

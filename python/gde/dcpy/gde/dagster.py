"""DCP's run backend: Dagster, through its webserver's GraphQL API. Implements lifecycle's
RunBackend (dcpy.lifecycle.launch.runs); `dcpy.gde.setup()` registers it, so launchers reach it
through `dcpy.lifecycle.launch.get_backend()` and lifecycle's `launch`, which validates, tags and
dedupes requests before they get here.

Each job's request goes in the config of the job's first op (JOB_OPS, mirroring apps/dagster).
Dagster's instance config (apps/dagster/dagster.yaml) runs one at a time per `product` or
`template` tag.

Configured by env: DAGSTER_URL, the webserver the API calls go to, and DAGSTER_PUBLIC_URL, the
one run links point at (default: DAGSTER_URL), for when people reach Dagster at another address
than the launcher does. Standard library only, so no Dagster install is needed to launch.
"""

import json
import os
import time
import urllib.request
from collections.abc import Callable

from dcpy.lifecycle.launch.runs import LaunchError, Run, RunStatus

URL_ENV_VAR = "DAGSTER_URL"
PUBLIC_URL_ENV_VAR = "DAGSTER_PUBLIC_URL"

LOCATION = "data-engineering"
REPOSITORY = "__repository__"

# job -> the op whose config takes the request. Mirrors the jobs in apps/dagster.
JOB_OPS = {
    "ingest": "run_ingest",
    "build": "build_request",
    "promote": "promote_build",
    "publish": "publish_draft",
    "package_datasets": "package_version",
    "distribute": "distribute_version",
    "collect": "collect_files",
}

# Dagster's run statuses, as lifecycle's. CANCELING is on its way out: not active.
STATUSES = {
    "QUEUED": RunStatus.queued,
    "NOT_STARTED": RunStatus.queued,
    "MANAGED": RunStatus.running,
    "STARTING": RunStatus.running,
    "STARTED": RunStatus.running,
    "SUCCESS": RunStatus.succeeded,
    "FAILURE": RunStatus.failed,
    "CANCELING": RunStatus.canceled,
    "CANCELED": RunStatus.canceled,
}
# Dagster's statuses of a run that hasn't finished and isn't on its way out.
ACTIVE = ["QUEUED", "NOT_STARTED", "STARTING", "STARTED"]

_RUN_FIELDS = (
    "runId jobName status creationTime startTime endTime tags { key value } "
    "stepStats { stepKey status startTime endTime }"
)

LAUNCH = (
    """
mutation($params: ExecutionParams!) {
  launchRun(executionParams: $params) {
    __typename
    ... on LaunchRunSuccess { run { %s } }
    ... on PythonError { message }
    ... on RunConfigValidationInvalid { errors { message } }
    ... on PipelineNotFoundError { message }
  }
}
"""
    % _RUN_FIELDS
)

RUNS = (
    """
query($filter: RunsFilter, $limit: Int) {
  runsOrError(filter: $filter, limit: $limit) {
    __typename
    ... on Runs { results { %s } }
    ... on PythonError { message }
    ... on InvalidPipelineRunsFilterError { message }
  }
}
"""
    % _RUN_FIELDS
)

RUN = (
    """
query($runId: ID!) {
  runOrError(runId: $runId) {
    __typename
    ... on Run { %s }
    ... on RunNotFoundError { message }
    ... on PythonError { message }
  }
}
"""
    % _RUN_FIELDS
)

TERMINATE = """
mutation($runId: String!) {
  terminateRun(runId: $runId) { __typename }
}
"""


def status(dagster_status: str) -> RunStatus:
    """Dagster's run status as lifecycle's. LaunchError for one it doesn't know."""
    try:
        return STATUSES[dagster_status]
    except KeyError:
        raise LaunchError(f"Unknown Dagster run status {dagster_status!r}") from None


def current_step(step_stats: list[dict]) -> str | None:
    """What a run is on, from its step stats: the step in progress (the latest started, if
    several), or else the last to finish. None before any step starts."""
    running = [
        s
        for s in step_stats
        if s.get("status") == "IN_PROGRESS"
        or (s.get("startTime") and not s.get("endTime") and not s.get("status"))
    ]
    if running:
        return max(running, key=lambda s: s.get("startTime") or 0)["stepKey"]
    finished = [s for s in step_stats if s.get("endTime")]
    if finished:
        return max(finished, key=lambda s: s["endTime"])["stepKey"]
    return None


def run_config(job: str, request: dict) -> dict:
    """The job's run config for a request (its JSON): the request in its first op's config."""
    if job not in JOB_OPS:
        raise LaunchError(f"No Dagster job for {job!r}; one of {', '.join(JOB_OPS)}")
    return {"ops": {JOB_OPS[job]: {"config": {"request": request}}}}


# (url, query, variables) -> the response's `data`
Transport = Callable[[str, str, dict], dict]


def http_transport(url: str, query: str, variables: dict) -> dict:
    req = urllib.request.Request(
        f"{url}/graphql",
        data=json.dumps({"query": query, "variables": variables}).encode(),
        headers={"Content-Type": "application/json"},
    )
    with urllib.request.urlopen(req, timeout=30) as resp:
        body = json.load(resp)
    if body.get("errors"):
        raise LaunchError(f"GraphQL errors: {body['errors']}")
    return body["data"]


class DagsterClient:
    """A RunBackend. Constructing one reads the env and makes no calls."""

    def __init__(
        self,
        url: str | None = None,
        public_url: str | None = None,
        transport: Transport | None = None,
    ):
        url = url or os.environ.get(URL_ENV_VAR)
        if not url:
            raise LaunchError(f"No Dagster URL: set {URL_ENV_VAR}")
        self.url = url.rstrip("/")
        self.public_url = (
            public_url or os.environ.get(PUBLIC_URL_ENV_VAR) or self.url
        ).rstrip("/")
        # The module default is looked up here, not at definition, so tests can swap it.
        self._transport = transport or http_transport

    def _gql(self, query: str, variables: dict) -> dict:
        return self._transport(self.url, query, variables)

    def run_url(self, run_id: str) -> str:
        return f"{self.public_url}/runs/{run_id}"

    def _run(self, raw: dict) -> Run:
        return Run(
            run_id=raw["runId"],
            job=raw.get("jobName", ""),
            status=status(raw["status"]),
            url=self.run_url(raw["runId"]),
            tags={t["key"]: t["value"] for t in raw.get("tags") or []},
            current_step=current_step(raw.get("stepStats") or []),
            created=raw.get("creationTime"),
            ended=raw.get("endTime"),
        )

    def _runs(
        self,
        tags: dict[str, str] | None = None,
        job: str | None = None,
        statuses: list[str] | None = None,
        limit: int = 20,
    ) -> list[Run]:
        run_filter: dict = {}
        if tags:
            run_filter["tags"] = [{"key": k, "value": v} for k, v in tags.items()]
        if job:
            run_filter["pipelineName"] = job
        if statuses:
            run_filter["statuses"] = statuses
        out = self._gql(RUNS, {"filter": run_filter, "limit": limit})["runsOrError"]
        if out["__typename"] != "Runs":
            raise LaunchError(f"Listing runs failed: {out}")
        return [self._run(r) for r in out["results"]]

    def runs(
        self,
        tags: dict[str, str] | None = None,
        job: str | None = None,
        limit: int = 20,
    ) -> list[Run]:
        """Runs matching every tag (and job), newest first, with their current steps, in one
        query."""
        return self._runs(tags=tags, job=job, limit=limit)

    def run(self, run_id: str) -> Run:
        out = self._gql(RUN, {"runId": run_id})["runOrError"]
        if out["__typename"] != "Run":
            raise LaunchError(f"Run {run_id}: {out}")
        return self._run(out)

    def active_run(self, job: str, tags: dict[str, str]) -> Run | None:
        found = self._runs(tags=tags, job=job, statuses=ACTIVE, limit=1)
        return found[0] if found else None

    def launch(self, job: str, request: dict, tags: dict[str, str]) -> Run:
        params = {
            "selector": {
                "repositoryLocationName": LOCATION,
                "repositoryName": REPOSITORY,
                "jobName": job,
            },
            "runConfigData": run_config(job, request),
            "executionMetadata": {
                "tags": [{"key": k, "value": v} for k, v in tags.items()]
            },
        }
        out = self._gql(LAUNCH, {"params": params})["launchRun"]
        if out["__typename"] != "LaunchRunSuccess":
            raise LaunchError(f"Launching {job} failed: {out}")
        return self._run(out["run"])

    def wait(self, run_id: str, timeout: float = 3600, poll: float = 5) -> Run:
        """Poll until the run finishes or the timeout passes; the run as last seen."""
        deadline = time.monotonic() + timeout
        while True:
            run = self.run(run_id)
            if not run.active or time.monotonic() >= deadline:
                return run
            time.sleep(poll)

    def terminate(self, run_id: str) -> None:
        """Stop a run (not part of RunBackend: for tests and operators)."""
        self._gql(TERMINATE, {"runId": run_id})

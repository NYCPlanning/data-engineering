"""Launch a request's job on Dagster, through its webserver's GraphQL API.

Every launcher (de-tools, the CLI, scripts) goes through `launch`, so they all get the same
behavior:

- The request is validated by its model first.
- Runs are tagged with a hash of the request (`request_hash`), so a launch identical to a run
  that's still queued or running returns that run instead of starting another.
- Runs are tagged with the product or ingest template they're for (`product`, `template`).
  Dagster's instance config (apps/dagster/dagster.yaml) runs one at a time per value.
- A build's config is checked against its recipe, when the recipe is here to read, and a build
  setting any key to other than its default is tagged `config=custom` (CONFIG_TAG). Values
  equal to their default don't count toward the request hash.

Configured by env: DAGSTER_URL, the webserver the API calls go to, and DAGSTER_PUBLIC_URL, the
one run links point at (default: DAGSTER_URL), for when people reach Dagster at another address
than the launcher does. Standard library only, so no Dagster install is needed to launch.
"""

import hashlib
import json
import os
import time
import urllib.request
from collections.abc import Callable
from dataclasses import dataclass, field, replace

from pydantic import BaseModel

from dcpy.lifecycle.launch.models import REQUESTS, BuildRequest

LOCATION = "data-engineering"
REPOSITORY = "__repository__"

# job -> the op whose config takes the request. Mirrors the jobs in apps/dagster.
JOB_OPS = {
    "ingest": "run_ingest",
    "build": "plan",
    "promote": "promote_build",
    "publish": "publish_draft",
    "distribute": "distribute_version",
}

REQUEST_HASH_TAG = "request_hash"
# On a build whose config differs from its recipe's defaults.
CONFIG_TAG = ("config", "custom")
# Statuses of a run that hasn't finished and isn't on its way out.
ACTIVE_STATUSES = ["QUEUED", "NOT_STARTED", "STARTING", "STARTED"]
TERMINAL_STATUSES = {"SUCCESS", "FAILURE", "CANCELED"}

_RUN_FIELDS = "runId jobName status creationTime startTime endTime tags { key value }"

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

STEP_STATS = """
query($filter: RunsFilter) {
  runsOrError(filter: $filter) {
    __typename
    ... on Runs { results { runId stepStats { stepKey status startTime endTime } } }
    ... on PythonError { message }
  }
}
"""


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


PARTITION_KEYS = """
query($assetKey: AssetKeyInput!) {
  assetNodeOrError(assetKey: $assetKey) {
    __typename
    ... on AssetNode {
      partitionKeys
      assetPartitionStatuses {
        __typename
        ... on DefaultPartitionStatuses { materializedPartitions }
      }
    }
    ... on AssetNotFoundError { message }
  }
}
"""

# A product's published versions are the materialized partitions of its `<product>/published`
# asset (see apps/dagster/builds/assets.py). The grid adds partitions for versions expected but
# not yet published, so a partition alone doesn't mean a published version.
PUBLISHED_ASSET = "published"


class LaunchError(Exception):
    pass


@dataclass(frozen=True)
class Run:
    run_id: str
    job: str
    status: str
    url: str
    tags: dict[str, str] = field(default_factory=dict)
    created: float | None = None
    started: float | None = None
    ended: float | None = None
    # True when a launch found this identical run in flight instead of starting one.
    existing: bool = False

    @property
    def active(self) -> bool:
        return self.status in ACTIVE_STATUSES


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


def validate(job: str, request: BaseModel | dict) -> BaseModel:
    """The job's request model, validated."""
    if job not in JOB_OPS:
        raise ValueError(f"Unknown job {job!r}; one of {', '.join(JOB_OPS)}")
    model = REQUESTS[job]
    data = request.model_dump() if isinstance(request, BaseModel) else request
    validated = model.model_validate(data)
    if isinstance(validated, BuildRequest) and validated.config:
        from dcpy.lifecycle.builds import plan

        plan.check_request_config(validated)
    return validated


def request_hash(job: str, request: BaseModel | dict) -> str:
    """Stable hash of a job and its validated request: two requests that validate to the same
    values (defaults filled in) hash the same. A build's config values equal to the recipe's
    defaults are dropped first, when the recipe is here to read."""
    model = validate(job, request)
    if isinstance(model, BuildRequest) and model.config:
        from dcpy.lifecycle.builds import plan

        model = plan.normalize_request_config(model)
    canonical = json.dumps(
        {"job": job, "request": model.model_dump(mode="json")},
        sort_keys=True,
        separators=(",", ":"),
    )
    return hashlib.sha256(canonical.encode()).hexdigest()[:16]


def run_tags(job: str, request: BaseModel | dict) -> dict[str, str]:
    """Tags for a run of the request: its hash, its product or template, and CONFIG_TAG on a
    build with non-default config."""
    model = validate(job, request)
    tags = {REQUEST_HASH_TAG: request_hash(job, model)}
    for key in ("product", "template"):
        value = getattr(model, key, None)
        if value:
            tags[key] = value
    if isinstance(model, BuildRequest) and model.config:
        from dcpy.lifecycle.builds import plan

        if plan.request_config_is_custom(model):
            tags[CONFIG_TAG[0]] = CONFIG_TAG[1]
    return tags


def run_config(job: str, request: BaseModel | dict) -> dict:
    model = validate(job, request)
    return {
        "ops": {JOB_OPS[job]: {"config": {"request": model.model_dump(mode="json")}}}
    }


class DagsterClient:
    def __init__(
        self,
        url: str | None = None,
        public_url: str | None = None,
        transport: Transport | None = None,
    ):
        url = url or os.environ.get("DAGSTER_URL")
        if not url:
            raise LaunchError("No Dagster URL: set DAGSTER_URL")
        self.url = url.rstrip("/")
        self.public_url = (
            public_url or os.environ.get("DAGSTER_PUBLIC_URL") or self.url
        ).rstrip("/")
        # The module default is looked up here, not at definition, so tests can swap it.
        self._transport = transport or http_transport

    def _gql(self, query: str, variables: dict) -> dict:
        return self._transport(self.url, query, variables)

    def run_url(self, run_id: str) -> str:
        return f"{self.public_url}/runs/{run_id}"

    def _run(self, raw: dict, existing: bool = False) -> Run:
        return Run(
            run_id=raw["runId"],
            job=raw.get("jobName", ""),
            status=raw["status"],
            url=self.run_url(raw["runId"]),
            tags={t["key"]: t["value"] for t in raw.get("tags") or []},
            created=raw.get("creationTime"),
            started=raw.get("startTime"),
            ended=raw.get("endTime"),
            existing=existing,
        )

    def runs(
        self,
        tags: dict[str, str] | None = None,
        job: str | None = None,
        statuses: list[str] | None = None,
        limit: int = 20,
    ) -> list[Run]:
        """Runs matching every tag (and job, statuses), newest first."""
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

    def run(self, run_id: str) -> Run:
        out = self._gql(RUN, {"runId": run_id})["runOrError"]
        if out["__typename"] != "Run":
            raise LaunchError(f"Run {run_id}: {out}")
        return self._run(out)

    def _asset_partitions(self, asset_key: list[str]) -> dict:
        out = self._gql(PARTITION_KEYS, {"assetKey": {"path": asset_key}})[
            "assetNodeOrError"
        ]
        if out["__typename"] != "AssetNode":
            raise LaunchError(f"Asset {'/'.join(asset_key)}: {out}")
        return out

    def current_steps(self, run_ids: list[str]) -> dict[str, str | None]:
        """Each run's current step (see current_step), by run id, in one query. Runs Dagster
        doesn't know are left out."""
        if not run_ids:
            return {}
        out = self._gql(STEP_STATS, {"filter": {"runIds": list(run_ids)}})[
            "runsOrError"
        ]
        if out["__typename"] != "Runs":
            raise LaunchError(f"Reading step stats failed: {out}")
        return {r["runId"]: current_step(r["stepStats"] or []) for r in out["results"]}

    def partition_keys(self, asset_key: list[str]) -> list[str]:
        """An asset's partition keys, in Dagster's order. Raises LaunchError for an unknown asset."""
        return list(self._asset_partitions(asset_key)["partitionKeys"])

    def materialized_partition_keys(self, asset_key: list[str]) -> list[str]:
        """An asset's materialized partition keys, in Dagster's partition order. Only for
        assets with dynamic or static partitions (Dagster's DefaultPartitionStatuses)."""
        out = self._asset_partitions(asset_key)
        statuses = out.get("assetPartitionStatuses") or {}
        if statuses.get("__typename") != "DefaultPartitionStatuses":
            raise LaunchError(
                f"Asset {'/'.join(asset_key)}: no materialized partitions to read "
                f"({statuses.get('__typename')})"
            )
        materialized = set(statuses["materializedPartitions"])
        return [k for k in out["partitionKeys"] if k in materialized]

    def published_versions(self, product: str) -> list[str]:
        """The product's published versions as Dagster knows them: its published asset's
        materialized partitions, oldest first."""
        return self.materialized_partition_keys([product, PUBLISHED_ASSET])

    def active_run(self, job: str, request: BaseModel | dict) -> Run | None:
        """The queued or running run of this exact request, if there is one."""
        found = self.runs(
            tags={REQUEST_HASH_TAG: request_hash(job, request)},
            job=job,
            statuses=ACTIVE_STATUSES,
            limit=1,
        )
        return found[0] if found else None

    def launch(self, job: str, request: BaseModel | dict) -> Run:
        """Launch the job for the request, or return the identical run already in flight.

        Two launchers submitting the same request at the same instant can both start a run;
        the product/template concurrency limit still keeps them from running at once."""
        model = validate(job, request)
        existing = self.active_run(job, model)
        if existing:
            return replace(existing, existing=True)
        params = {
            "selector": {
                "repositoryLocationName": LOCATION,
                "repositoryName": REPOSITORY,
                "jobName": job,
            },
            "runConfigData": run_config(job, model),
            "executionMetadata": {
                "tags": [
                    {"key": k, "value": v} for k, v in run_tags(job, model).items()
                ]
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
            if run.status in TERMINAL_STATUSES or time.monotonic() >= deadline:
                return run
            time.sleep(poll)


def launch(job: str, request: BaseModel | dict, url: str | None = None) -> Run:
    """Launch on the Dagster at `url` (default: DAGSTER_URL). See DagsterClient.launch."""
    return DagsterClient(url).launch(job, request)

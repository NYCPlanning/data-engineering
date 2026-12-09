"""Launching a request: the same behavior for every launcher (a web page, the CLI, scripts),
whichever backend runs the job (dcpy.lifecycle.launch.runs).

- The request is validated by its model first.
- Runs are tagged with a hash of the request (`request_hash`), so a launch identical to a run
  that's still queued or running returns that run instead of starting another.
- Runs are tagged with the product or ingest template they're for (`product`, `template`), so a
  backend can run one at a time per value.
- A build's config is checked against its recipe, when the recipe is here to read, and a build
  setting any key to other than its default is tagged `config=custom` (CONFIG_TAG). Values
  equal to their default don't count toward the request hash.
"""

import hashlib
import json
from dataclasses import replace

from pydantic import BaseModel

from dcpy.lifecycle.launch.models import REQUESTS, BuildRequest
from dcpy.lifecycle.launch.runs import Run, RunBackend, get_backend

REQUEST_HASH_TAG = "request_hash"
# On a build whose config differs from its recipe's defaults.
CONFIG_TAG = ("config", "custom")
# The tags naming what a run is for: one per job's request, when it has the field.
SUBJECT_TAGS = ("product", "template")


def validate(job: str, request: BaseModel | dict) -> BaseModel:
    """The job's request model, validated."""
    if job not in REQUESTS:
        raise ValueError(f"Unknown job {job!r}; one of {', '.join(REQUESTS)}")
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
    for key in SUBJECT_TAGS:
        value = getattr(model, key, None)
        if value:
            tags[key] = value
    if isinstance(model, BuildRequest) and model.config:
        from dcpy.lifecycle.builds import plan

        if plan.request_config_is_custom(model):
            tags[CONFIG_TAG[0]] = CONFIG_TAG[1]
    return tags


def active_run(
    job: str, request: BaseModel | dict, backend: RunBackend | None = None
) -> Run | None:
    """The queued or running run of this exact request, if there is one."""
    backend = backend or get_backend()
    return backend.active_run(job, {REQUEST_HASH_TAG: request_hash(job, request)})


def launch(
    job: str, request: BaseModel | dict, backend: RunBackend | None = None
) -> Run:
    """Launch the job for the request, or return the identical run already in flight
    (`existing` set). Two launchers submitting the same request at the same instant can both
    start a run; a backend's one-at-a-time limit per product or template still keeps them
    from running at once."""
    backend = backend or get_backend()
    model = validate(job, request)
    tags = run_tags(job, model)
    existing = backend.active_run(job, {REQUEST_HASH_TAG: tags[REQUEST_HASH_TAG]})
    if existing:
        return replace(existing, existing=True)
    return backend.launch(job, model.model_dump(mode="json"), tags)

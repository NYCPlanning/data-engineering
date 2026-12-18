"""The `ingest` job: one dcpy ingest, for the IngestRequest in its config.

Config is a single field, `request`, holding the request as JSON (dcpy.lifecycle.launch's
IngestRequest), validated in the op:

    ops:
      run_ingest:
        config:
          request: {template: bpl_libraries, push: true}

The versions it archives are reported as partitions of the dataset assets, in the run. When the
version is already archived, dcpy exits before downloading and nothing is reported.
"""

import os
import shutil

from run_data import use_run_dir

from dagster import Field, OpExecutionContext, Permissive, job, op
from dcpy.lifecycle import config as lifecycle_config
from dcpy.lifecycle.ingest import run
from dcpy.lifecycle.ingest.run import IngestResult
from dcpy.lifecycle.launch import IngestRequest
from dcpy.lifecycle.scripts import ingest as ingest_script

from . import reporting

JOB_NAME = "ingest"
OP_NAME = "run_ingest"


def run_config(request: IngestRequest) -> dict:
    """The job's run config for a request."""
    return {"ops": {OP_NAME: {"config": {"request": request.model_dump()}}}}


def _keep_staging() -> bool:
    return os.environ.get("DCPY_KEEP_STAGING", "").strip().lower() in {
        "1",
        "true",
        "yes",
    }


@op(
    name=OP_NAME,
    config_schema={
        "request": Field(
            Permissive(),
            description="dcpy.lifecycle.launch.IngestRequest, as JSON "
            "(`dcpy lifecycle launch schema ingest`)",
        )
    },
)
def ingest_op(context: OpExecutionContext) -> None:
    request = IngestRequest.model_validate(context.op_config["request"])
    result = run_request(context, request)
    if result.already_archived:
        return

    archives = [reporting.Archive(a.key, a.version) for a in result.archived]
    reporting.add_partitions(context.instance, archives)
    store = lifecycle_config.connector_name("ingest", "default_datasets_connector")
    for archive in archives:
        context.log_event(
            reporting.materialization(
                archive, template=request.template, store=store, run_id=context.run_id
            )
        )


def run_request(context: OpExecutionContext, request: IngestRequest) -> IngestResult:
    """dcpy's ingest for the request, staged in a directory of the run's own."""
    use_run_dir(context)
    context.log.info(f"Request: {request.model_dump_json()}")

    # One staging dir per run: two runs on the runner at once mustn't share one. Under the
    # run's own data dir when it has one (run_data), so it's read here, not at import.
    staging_dir = (
        lifecycle_config.local_data_path_for_stage(run.LIFECYCLE_STAGE)
        / run.INGEST_STAGING_DIR.name
        / context.run_id
    )
    keep = not request.push or _keep_staging()
    try:
        result = ingest_script.run_request(request, staging_dir=staging_dir)
    finally:
        if keep:
            context.log.info(f"Keeping staging dir {staging_dir}")
        else:
            shutil.rmtree(staging_dir, ignore_errors=True)

    if result.already_archived:
        context.log.info(
            f"{request.template} {result.version} is already archived; nothing to do"
        )
    else:
        context.log.info(
            "Archived "
            + (", ".join(f"{a.key} {a.version}" for a in result.archived) or "nothing")
        )
    return result


@job(
    name=JOB_NAME,
    description="Ingest one template (dcpy.lifecycle.launch.IngestRequest in the config).",
)
def ingest_job():
    ingest_op()

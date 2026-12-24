"""The `ingest` job: one dcpy ingest, for the IngestRequest in its config, one op per stage.

Config is a single field, `request`, holding the request as JSON (dcpy.lifecycle.launch's
IngestRequest), validated by the first op:

    ops:
      run_ingest:
        config:
          request: {template: bpl_libraries, push: true}

`run_ingest` takes the request (launchers and de-tools write run config naming it) and hands it
on; then each op is one dcpy.lifecycle.ingest.run call, passing the receipts the stages return
(as JSON): plan → extract (the raw file, pushed to the raw store) → transform (each dataset,
pushed to the datasets store). transform reports the versions it archived as partitions of the
dataset assets, from its receipt. When the version is archived already, plan says so, extract
and transform have nothing to do, and nothing is reported.

Lifecycle stages each op's work in the run's own data dir (run_data.use_run_dir), which goes
once the run is over.
"""

from run_data import use_run_dir

from dagster import Field, OpExecutionContext, Out, Permissive, job, op
from dcpy.lifecycle.ingest import run
from dcpy.lifecycle.launch import IngestRequest

from . import reporting

JOB_NAME = "ingest"
OP_NAME = "run_ingest"


def run_config(request: IngestRequest) -> dict:
    """The job's run config for a request."""
    return {"ops": {OP_NAME: {"config": {"request": request.model_dump()}}}}


@op(
    name=OP_NAME,
    config_schema={
        "request": Field(
            Permissive(),
            description="dcpy.lifecycle.launch.IngestRequest, as JSON "
            "(`dcpy lifecycle launch schema ingest`)",
        )
    },
    out=Out(dict),
)
def request_op(context: OpExecutionContext) -> dict:
    """The request, validated."""
    request = IngestRequest.model_validate(context.op_config["request"])
    context.log.info(f"Request: {request.model_dump_json()}")
    return request.model_dump(mode="json")


@op(name="ingest_plan", out=Out(dict))
def plan_op(context: OpExecutionContext, request: dict) -> dict:
    use_run_dir(context)
    planned = run.plan(IngestRequest.model_validate(request))
    if planned.already_archived:
        context.log.info(
            f"{planned.template} {planned.version} is already archived; nothing to do"
        )
    else:
        context.log.info(
            f"{planned.template}: version {planned.version or 'from the source'}"
        )
    return planned.model_dump(mode="json")


@op(name="ingest_extract", out=Out(dict))
def extract_op(context: OpExecutionContext, planned: dict) -> dict:
    use_run_dir(context)
    extracted = run.extract(run.Planned.model_validate(planned))
    context.log.info(f"Raw: {extracted.location}")
    return extracted.model_dump(mode="json")


@op(name="ingest_transform")
def transform_op(context: OpExecutionContext, planned: dict, extracted: dict) -> None:
    use_run_dir(context)
    transformed = run.transform(
        run.Planned.model_validate(planned), run.Extracted.model_validate(extracted)
    )
    report(context, transformed, template=planned["request"]["template"])


def report(
    context: OpExecutionContext, transformed: run.Transformed, *, template: str
) -> None:
    """The versions the run archived, as partitions of the dataset assets."""
    context.log.info(
        "Archived "
        + (", ".join(str(a) for a in transformed.archived) or "nothing")
        + (f" ({transformed.note})" if transformed.note else "")
    )
    archives = [reporting.Archive(a.id, a.version) for a in transformed.archived]
    reporting.add_partitions(context.instance, archives)
    for archive, location in zip(archives, transformed.archived):
        context.log_event(
            reporting.materialization(
                archive,
                template=template,
                store=location.connector,
                run_id=context.run_id,
            )
        )


@job(
    name=JOB_NAME,
    description="Ingest one template (dcpy.lifecycle.launch.IngestRequest in the config).",
)
def ingest_job():
    planned = plan_op(request_op())
    transform_op(planned, extract_op(planned))

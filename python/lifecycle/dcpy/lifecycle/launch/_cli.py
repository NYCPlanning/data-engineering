import json

import typer

from dcpy.lifecycle.launch import choices
from dcpy.lifecycle.launch.models import REQUESTS, json_schemas

app = typer.Typer(add_completion=False)


@app.command("schema")
def _cli_schema(
    job: str = typer.Argument(None, help=f"One of {', '.join(REQUESTS)}. Blank: all."),
):
    """Print the launch request's JSON schema."""
    schemas = json_schemas()
    if job and job not in schemas:
        raise typer.BadParameter(f"Unknown job {job!r}; one of {', '.join(REQUESTS)}")
    typer.echo(json.dumps(schemas[job] if job else schemas, indent=2))


@app.command("choices")
def _cli_choices(
    product: str = typer.Option(
        None,
        "--product",
        "-p",
        help="Product: also list its datasets and destinations",
    ),
):
    """Print the values launch requests' fields can take."""
    out: dict = {
        "products": choices.products(),
        "ingest_templates": choices.ingest_templates(),
        "templates_taking_version": choices.templates_taking_version(),
        "ingest_groups": choices.ingest_groups(),
    }
    if product:
        out["datasets"] = choices.datasets(product)
        out["destinations"] = choices.destinations(product)
    typer.echo(json.dumps(out, indent=2))


@app.command("run")
def _cli_run(
    job: str = typer.Argument(..., help=f"One of {', '.join(REQUESTS)}"),
    request: str = typer.Argument(..., help="The launch request, as JSON"),
    url: str = typer.Option(
        None, "--url", help="Dagster webserver. Blank: DAGSTER_URL."
    ),
    wait: bool = typer.Option(
        False, "--wait", help="Wait for the run to finish; exit 1 unless it succeeds"
    ),
    timeout: int = typer.Option(3600, "--timeout", help="Seconds to wait"),
):
    """Launch the job on Dagster, or return the identical run already queued or running."""
    from dcpy.lifecycle.launch import dagster

    client = dagster.DagsterClient(url)
    run = client.launch(job, json.loads(request))
    note = " (already queued or running)" if run.existing else ""
    typer.echo(f"run {run.run_id}: {run.url}{note}")
    if not wait:
        return
    run = client.wait(run.run_id, timeout=timeout)
    typer.echo(f"run {run.run_id}: {run.status}")
    if run.status != "SUCCESS":
        raise typer.Exit(1)

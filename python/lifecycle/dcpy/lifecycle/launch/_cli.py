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
        help="Metadata product: also list its datasets and destinations",
    ),
):
    """Print the values launch requests' fields can take."""
    out: dict = {
        "build_products": choices.build_products(),
        "publishing_products": choices.publishing_products(),
        "metadata_products": choices.metadata_products(),
        "ingest_templates": choices.ingest_templates(),
        "templates_taking_version": choices.templates_taking_version(),
    }
    if product:
        out["datasets"] = choices.datasets(product)
        out["destinations"] = choices.destinations(product)
    typer.echo(json.dumps(out, indent=2))

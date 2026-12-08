import json

import typer

from dcpy.lifecycle.launch import choices
from dcpy.lifecycle.launch.models import REQUESTS, BuildRequest, json_schemas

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
        help="Product: also list its datasets, destinations and their tags and types",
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
        out["destination_tags"] = choices.destination_tags(product)
        out["destination_types"] = choices.destination_types(product)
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
    config_pairs: list[str] = typer.Option(
        [],
        "--config",
        "-c",
        help="build only: override a key of the recipe's build config, as key=value, "
        "typed by the recipe's declaration. Repeatable.",
    ),
):
    """Launch the job on Dagster, or return the identical run already queued or running."""
    from dcpy.lifecycle.launch import dagster

    data = json.loads(request)
    if config_pairs:
        data["config"] = {**data.get("config", {}), **_config(job, data, config_pairs)}
    client = dagster.DagsterClient(url)
    run = client.launch(job, data)
    note = " (already queued or running)" if run.existing else ""
    typer.echo(f"run {run.run_id}: {run.url}{note}")
    if not wait:
        return
    run = client.wait(run.run_id, timeout=timeout)
    typer.echo(f"run {run.run_id}: {run.status}")
    if run.status != "SUCCESS":
        raise typer.Exit(1)


def _config(job: str, data: dict, pairs: list[str]) -> dict:
    """`key=value` overrides for a build request, parsed as its recipe declares them."""
    from dcpy.lifecycle.builds import plan, recipe_config

    if job != "build":
        raise typer.BadParameter("--config is for build requests")
    request = BuildRequest.model_validate({**data, "config": {}})
    recipe_path = plan.request_recipe_path(request, plan.PRODUCTS_DIR)
    if not recipe_path.exists():
        raise typer.BadParameter(
            f"--config needs the recipe to type values, and {recipe_path} isn't here: "
            "give the config in the request JSON instead"
        )
    return recipe_config.parse_overrides(plan.declared_config(recipe_path) or {}, pairs)

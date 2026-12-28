from pathlib import Path

import typer

from dcpy.lifecycle import distribute
from dcpy.lifecycle.launch import DistributeRequest
from dcpy.lifecycle.models import make_results_table

app = typer.Typer()


@app.command("from_local")
def _dist_from_local(
    product: str,
    dataset: str,
    version: str,
    package_path: Path = typer.Argument(),
    dataset_destination_id: str = typer.Argument(),
    publish: bool = typer.Option(
        False,
        "-p",
        "--publish",
        help="Publish the Revision? Or leave it open.",
    ),
    metadata_only: bool = typer.Option(
        False,
        "-z",
        "--metadata-only",
        help="Only push metadata (including attachments).",
    ),
):
    result = distribute.to_dataset_destination(
        product=product,
        dataset=dataset,
        version=version,
        destination_id=dataset_destination_id,
        publish=publish,
        package_path=package_path,
        metadata_only=metadata_only,
    )
    typer.echo(make_results_table([result]))
    if not result.success:
        raise typer.Exit(1)


@app.command("product")
def _dist_product(
    product: str,
    version: str = typer.Option(
        None,
        "--version",
        help="Version to distribute. Blank: the product's newest published version.",
    ),
    destination_ids: list[str] = typer.Option(
        [], "-i", "--destination-ids", help="Destination ids"
    ),
    datasets: list[str] = typer.Option([], "-d", "--datasets", help="Datasets"),
    destination_tags: list[str] = typer.Option(
        [], "-t", "--dest-tag", help="Destination tag to filter for."
    ),
    destination_types: list[str] = typer.Option(
        [], "-y", "--dest-types", help="Destination type to filter for."
    ),
    publish: bool = typer.Option(
        False, "-p", "--publish", help="Publish the Socrata revision? Or leave it open."
    ),
    metadata_only: bool = typer.Option(
        False,
        "-m",
        "--metadata-only",
        help="Only push metadata (including attachments).",
    ),
    dry_run: bool = typer.Option(
        False, "--dry-run", help="Only list the destinations."
    ),
):
    """Push a product version's dataset packages, from the published store, to their
    destinations. Each push leaves a receipt."""
    from dcpy.lifecycle.distribute import requests

    request = DistributeRequest(
        product=product,
        version=version,
        destination_ids=destination_ids,
        datasets=datasets,
        destination_tags=destination_tags,
        destination_types=destination_types,
        publish=publish,
        metadata_only=metadata_only,
        dry_run=dry_run,
    )
    results = requests.run_request(request)
    typer.echo(make_results_table(results))
    if not all(r.success for r in results):
        raise typer.Exit(1)

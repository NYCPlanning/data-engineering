from itertools import groupby

import typer

from dcpy.lifecycle import distribute, package, product_metadata
from dcpy.lifecycle import models as event_result
from dcpy.lifecycle.launch import DistributeRequest
from dcpy.utils.logging import logger

# More destinations than this in one run is more likely a filter mistake than intended.
MAX_DESTINATIONS = 100


def get_destinations_by_product_dataset_and_type(
    prod_ds_dest_filters, org_md
) -> list[list[str]]:
    dest_paths = org_md.query_product_dataset_destinations(**prod_ds_dest_filters)

    dests_with_type = [
        {
            "path": p,
            "type": org_md.get_product_dataset_destinations(p).type,
            "product": p.split(".")[0],
            "dataset": p.split(".")[1],
        }
        for p in dest_paths
    ]

    grouped_by_product_dataset_and_type = [
        list([d["path"] for d in dests])
        for _, dests in groupby(
            dests_with_type, lambda d: f"{d['product']}-{d['dataset']}-{d['type']}"
        )
    ]
    return grouped_by_product_dataset_and_type


def run(
    *,
    prod_ds_dest_filters,
    source_id,
    destination_ids=None,
    metadata_only=False,
    publish=False,
    validate_dataset_files=False,
    max_destinations=MAX_DESTINATIONS,
    dry_run=False,
    version: str | None = None,
) -> list[event_result.DistributeResult]:
    """Package and Distribute to dataset destinations.

    Destinations are batched by product, dataset, and destination type.
    Files for the dataset are assembled, then distributed to the destinations.
    """
    org_md = product_metadata.load()

    # If destination_ids provided, add them to the destination_filter
    if destination_ids:
        if "destination_filter" not in prod_ds_dest_filters:
            prod_ds_dest_filters["destination_filter"] = {}
        prod_ds_dest_filters["destination_filter"]["ids"] = set(destination_ids)

    destinations = get_destinations_by_product_dataset_and_type(
        prod_ds_dest_filters, org_md
    )

    # Sanity check that we're not accidently distributing way to much (ie. every destination)
    total_destinations = len(sum(destinations, []))
    logger.info(f"Found destinations: {destinations}")
    assert total_destinations > 0, "Found no destinations for provided filters"
    assert total_destinations <= max_destinations, (
        f"Filters returned {total_destinations} destinations, which exceeds max allowed ({max_destinations})"
    )

    results: list[event_result.DistributeResult] = []
    for batch in destinations:
        product, dataset, _ = batch[0].split(".")

        # Get version from dataset current_version attribute
        # This is set in product metadata via dataset_defaults.current_version
        # and can be overridden at destination level if needed
        destination = org_md.get_product_dataset_destinations(batch[0])
        dataset_obj = org_md.product(product).dataset(dataset)
        dataset_version = version or (
            destination.current_version or dataset_obj.attributes.current_version
        )
        assert dataset_version, f"No current_version found for {product}.{dataset}"

        if dry_run:
            results += [
                event_result.DistributeResult(
                    product=product,
                    dataset=dataset,
                    version=dataset_version,
                    success=True,
                    destination_id=b.split(".")[2],
                    result_summary="Dry Run",
                    result_details="Nothing to report.",
                )
                for b in batch
            ]
            continue
        logger.info(
            f"Beginning Package + Assembling files for destinations: {', '.join(batch)}"
        )
        package_result = package.assemble_dataset_package(
            source_id=source_id,
            product=product,
            dataset=dataset,
            version=dataset_version,
            validate_dataset_files=validate_dataset_files,
        )
        if not package_result.success:
            result = event_result.DistributeResult(
                destination_id=",".join(batch),
                **package_result.model_dump(),
            )
            results.append(result)
            continue

        assert package_result.package_path
        results += [
            distribute.to_dataset_destination(
                product=product,
                dataset=dataset,
                destination_id=b.split(".")[2],
                version=dataset_version,
                package_path=package_result.package_path,
                metadata_only=metadata_only,
                publish=publish,
            )
            for b in batch
        ]

    return results


def request_filters(request: DistributeRequest) -> dict:
    """The request's product, datasets and destination filters, as `run` and
    OrgMetadata.query_product_dataset_destinations take them."""
    destination_filter: dict = {
        "tags": set(request.destination_tags),
        "types": set(request.destination_types),
    }
    if request.destination_ids:
        destination_filter["ids"] = set(request.destination_ids)
    return {
        "product_ids": {request.product},
        "dataset_ids": set(request.datasets),
        "destination_filter": destination_filter,
    }


def request_destinations(request: DistributeRequest, org_md=None) -> list[str]:
    """The destinations (product.dataset.destination_id) the request distributes to: what a dry
    run lists."""
    org_md = org_md or product_metadata.load()
    return org_md.query_product_dataset_destinations(**request_filters(request))


def run_request(request: DistributeRequest) -> list[event_result.DistributeResult]:
    return run(
        source_id=request.source,
        prod_ds_dest_filters=request_filters(request),
        metadata_only=request.metadata_only,
        publish=request.publish,
        validate_dataset_files=request.validate_dataset_files,
        dry_run=request.dry_run,
        version=request.version,
    )


app = typer.Typer()


@app.command("product")
def package_and_distribute_product(
    product: str,
    source: str,
    destination_ids: list[str] = typer.Option(
        [],
        "-i",
        "--destination-ids",
        help="List of destination IDs",
    ),
    datasets: list[str] = typer.Option(
        [],
        "-d",
        "--datasets",
        help="List of Datasets",
    ),
    destination_tags: list[str] = typer.Option(
        [],
        "-t",
        "--dest-tag",
        help="Destination tag to filter for.",
    ),
    destination_types: list[str] = typer.Option(
        [],
        "-y",
        "--dest-types",
        help="Destination tag to filter for.",
    ),
    # Overrides
    publish: bool = typer.Option(
        False,
        "-p",
        "--publish",
        help="Publish the Socrata Revision? Or leave it open.",
    ),
    metadata_only: bool = typer.Option(
        False,
        "-m",
        "--metadata-only",
        help="Only push metadata (including attachments).",
    ),
    validate_dataset_files: bool = typer.Option(
        False,
        "-v",
        "--validate",
        help="Validate assembled dataset files?",
    ),
    dry_run: bool = typer.Option(
        False,
        "--dry-run",
        help="Perform a dry run (will just list destinations).",
    ),
    version: str = typer.Option(
        None,
        "--version",
        help="Version to distribute. Blank: each dataset's current_version.",
    ),
):
    request = DistributeRequest(
        product=product,
        source=source,
        version=version,
        destination_ids=destination_ids,
        datasets=datasets,
        destination_tags=destination_tags,
        destination_types=destination_types,
        publish=publish,
        metadata_only=metadata_only,
        validate_dataset_files=validate_dataset_files,
        dry_run=dry_run,
    )
    results = run_request(request)

    typer.echo(event_result.make_results_table(results))
    if any([not r.success for r in results]):
        msg = f"Distribution for {product} finished, but issues occurred!"
        logger.error(msg)
        raise Exception(msg)
    logger.info("Finished distributing batches with no errors.")

"""Running a DistributeRequest: each destination it picks gets its dataset's package at the
version, read from the published store. Nothing else is read: no source, no build."""

from pathlib import Path
from tempfile import TemporaryDirectory

from dcpy.lifecycle import distribute, product_metadata
from dcpy.lifecycle.launch import DistributeRequest
from dcpy.lifecycle.models import DistributeResult
from dcpy.lifecycle.stores import packages
from dcpy.utils.logging import logger

# More destinations than this in one run is more likely a filter mistake than intended.
MAX_DESTINATIONS = 100


def request_filters(request: DistributeRequest) -> dict:
    """The request's product, datasets and destination filters, as
    OrgMetadata.query_product_dataset_destinations takes them."""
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


def run_request(request: DistributeRequest) -> list[DistributeResult]:
    org_md = product_metadata.load()
    destinations = request_destinations(request, org_md)
    logger.info(f"Found destinations: {destinations}")
    assert destinations, "Found no destinations for provided filters"
    assert len(destinations) <= MAX_DESTINATIONS, (
        f"Filters returned {len(destinations)} destinations, which exceeds max allowed "
        f"({MAX_DESTINATIONS})"
    )

    results: list[DistributeResult] = []
    with TemporaryDirectory() as tmp:
        # (dataset, version) -> its package, pulled once, or why it couldn't be
        pulled: dict[tuple[str, str], Path | Exception] = {}
        for path in destinations:
            product, dataset, destination_id = path.split(".")
            version = request.version or product_metadata.current_version(
                org_md, product, dataset, destination_id
            )
            assert version, f"No current_version found for {product}.{dataset}"

            def result(**kwargs) -> DistributeResult:
                return DistributeResult(
                    product=product,
                    dataset=dataset,
                    version=version,
                    destination_id=destination_id,
                    **kwargs,
                )

            if request.dry_run:
                results.append(
                    result(
                        success=True,
                        result_summary="Dry Run",
                        result_details="Nothing to report.",
                    )
                )
                continue

            if (dataset, version) not in pulled:
                try:
                    pulled[(dataset, version)] = packages.pull_package(
                        product, version, dataset, Path(tmp) / dataset / version
                    )
                except Exception as e:
                    pulled[(dataset, version)] = e
            package = pulled[(dataset, version)]
            if isinstance(package, Exception):
                results.append(
                    result(
                        success=False,
                        result_summary="Failed to read the package",
                        result_details=str(package),
                    )
                )
                continue

            logger.info(f"Distributing {path} at {version}")
            results.append(
                distribute.from_package(
                    product,
                    dataset,
                    version,
                    destination_id,
                    package,
                    publish=request.publish,
                    metadata_only=request.metadata_only,
                )
            )
    return results

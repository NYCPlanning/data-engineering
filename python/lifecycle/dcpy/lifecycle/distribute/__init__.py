from pathlib import Path

from dcpy.lifecycle import events, product_metadata
from dcpy.lifecycle.connector_registry import connectors
from dcpy.lifecycle.distribute import storage
from dcpy.lifecycle.models import DistributeResult
from dcpy.product_metadata.keys import DestinationKey
from dcpy.product_metadata.models.metadata.product import STORAGE_DESTINATION_TYPE
from dcpy.utils.logging import logger


def distribute_build(
    build_path: Path,
    destination_key: str,
    version: str,
    *,
    publish: bool = False,
    metadata_only: bool = False,
) -> DistributeResult:
    """Distribute a build to a destination using a full destination key.

    Args:
        build_path: Path to the build output directory
        destination_key: Full destination key in format {product}.{dataset}.{destination}
        version: Build version
        publish: Whether to publish the distribution (e.g., Socrata revisions)
        metadata_only: Only push metadata (including attachments), not data files

    Returns:
        DistributeResult with success status and details
    """
    # Parse destination key
    try:
        dest_key = DestinationKey.from_path_str(destination_key)
    except (ValueError, IndexError) as e:
        logger.error(f"Invalid destination key format: {destination_key}")
        return DistributeResult(
            product="",
            dataset="",
            version=version,
            destination_id=destination_key,
            local_package_path=build_path,
            success=False,
            result_summary="Invalid destination key format",
            result_details=str(e),
        )

    # Use the existing to_dataset_destination function
    return to_dataset_destination(
        product=dest_key.product,
        dataset=dest_key.dataset,
        version=version,
        destination_id=dest_key.destination_id,
        package_path=build_path,
        publish=publish,
        metadata_only=metadata_only,
    )


def to_dataset_destination(
    product: str,
    dataset: str,
    version: str,
    destination_id: str,
    package_path: Path,
    *,
    publish,
    metadata_only,
) -> DistributeResult:
    """Distribute a dataset and specific dataset_destination_id.

    Requires fully rendered template, ie there should be no template variables in the metadata
    """
    org_md = product_metadata.load()
    ds_md = org_md.product(product).dataset(dataset)
    dest = ds_md.get_destination(destination_id)
    dest_type = dest.type

    def dist_result(**remaining_kwargs):
        return DistributeResult(
            product=product,
            dataset=dataset,
            version=version,
            destination_id=destination_id,
            local_package_path=package_path,
            **remaining_kwargs,
        )

    try:
        if dest_type == STORAGE_DESTINATION_TYPE:
            result = storage.push(
                connectors=connectors,
                metadata=ds_md,
                product=product,
                dataset=dataset,
                destination_id=destination_id,
                version=version,
                package_path=package_path,
                publish=publish,
                metadata_only=metadata_only,
            )
        else:
            result = connectors.push[dest_type].push(
                key=f"{product}.{dataset}.{destination_id}",
                version=version,
                dataset_package_path=package_path,
                publish=publish,
                metadata_only=metadata_only,
            )
            # Storage destinations aren't in the version catalog: nothing listens for them.
            events.emit(
                events.DatasetDistributed(
                    store=dest_type,
                    product=product,
                    dataset=dataset,
                    destination_id=destination_id,
                    version=version,
                    published=publish,
                )
            )
        return dist_result(
            success=True,
            result_summary="Distribution succeeded",
            result_details=str(result),
        )
    except Exception as e:
        return dist_result(
            success=False,
            result_summary="Distribution Failed",
            result_details=str(e),
        )


def from_package(
    product: str,
    dataset: str,
    version: str,
    destination_id: str,
    package_path: Path,
    *,
    publish: bool,
    metadata_only: bool,
) -> DistributeResult:
    """Push a dataset's package (pulled from the published store to `package_path`) to one
    destination, and write a receipt of the push next to the package."""
    from dcpy.lifecycle.stores import packages

    result = to_dataset_destination(
        product=product,
        dataset=dataset,
        version=version,
        destination_id=destination_id,
        package_path=package_path,
        publish=publish,
        metadata_only=metadata_only,
    )
    if not result.success:
        return result
    destination = (
        product_metadata.load()
        .product(product)
        .dataset(dataset)
        .get_destination(destination_id)
    )
    try:
        receipt = packages.write_receipt(
            packages.Receipt(
                product=product,
                version=version,
                dataset=dataset,
                destination_id=destination_id,
                destination_type=destination.type,
                pushed_at=packages.now(),
                package=packages.package_key(product, version, dataset),
                files=packages.files(package_path),
                publish=publish,
                metadata_only=metadata_only,
                result_summary=result.result_summary,
                result_details=result.result_details,
            )
        )
    except Exception as e:
        # The push happened, but without its receipt there's no record of it.
        return result.model_copy(
            update={
                "success": False,
                "result_summary": "Pushed, but writing its receipt failed",
                "result_details": f"{e}\nThe push: {result.result_details}",
            }
        )
    return result.model_copy(update={"receipt": receipt})

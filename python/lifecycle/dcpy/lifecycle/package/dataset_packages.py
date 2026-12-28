"""The stopgap: a product version's dataset packages made from BYTES after publish, kept in the
published store at `{product}/{version}/packages/{dataset}/` (dcpy.lifecycle.stores.packages).
Distribute pushes them from there.

Each package is assembled from a source: a destination in the dataset's product metadata
whose files are pulled through the connector of its type (e.g. BYTES, where GIS edits our
published files by hand). A version published with a dataset's package from its build
(`published/package/{dataset}/`, a recipe `package` section) already has it: packaging that
dataset at that version is refused. The path goes once GIS's steps move into package
sections."""

from pathlib import Path
from tempfile import TemporaryDirectory

from dcpy.lifecycle import product_metadata
from dcpy.lifecycle.launch import PackageRequest
from dcpy.lifecycle.models import PackageAssembleResult
from dcpy.lifecycle.package import assemble
from dcpy.lifecycle.stores import packages
from dcpy.utils.logging import logger


def package_dataset(
    *,
    product: str,
    dataset: str,
    version: str,
    source_id: str,
    validate_dataset_files: bool = False,
) -> PackageAssembleResult:
    """Assemble the dataset's package from `source_id` and write it to the published store.
    A package already there with the same files is skipped; a different one fails, as does a
    version published with the dataset's package from its build."""
    try:
        packages.check_not_published_with(product, dataset=dataset, version=version)
    except ValueError as e:
        return PackageAssembleResult(
            product=product,
            dataset=dataset,
            version=version,
            source_id=source_id,
            success=False,
            result_summary="Published with its package",
            result_details=str(e),
        )
    with TemporaryDirectory() as tmp:
        result = assemble.assemble_dataset_package(
            product=product,
            dataset=dataset,
            version=version,
            source_id=source_id,
            path_override=Path(tmp),
            validate_dataset_files=validate_dataset_files,
        )
        # The local folder goes with the temporary directory.
        result = result.model_copy(update={"package_path": None})
        if not result.success:
            return result
        dataset_md = (
            product_metadata.load(version=version).product(product).dataset(dataset)
        )
        local = Path(tmp) / product / dataset / version
        try:
            key, written = packages.push_package(
                product,
                version,
                dataset,
                local,
                generated=assemble.generated_files(dataset_md),
            )
        except Exception as e:
            return result.model_copy(
                update={
                    "success": False,
                    "result_summary": "Failed to write the package",
                    "result_details": str(e),
                }
            )
    return result.model_copy(
        update={
            "key": key,
            "written": written,
            "result_summary": "Packaged" if written else "Already packaged, same files",
        }
    )


def request_datasets(request: PackageRequest, org_md=None) -> list[str]:
    """The datasets the request packages: those named, else every dataset of the product
    with the source among its destinations."""
    if request.datasets:
        return list(request.datasets)
    org_md = org_md or product_metadata.load()
    return sorted(
        ds.id
        for ds in org_md.product(request.product).get_datasets_by_id().values()
        if any(d.id == request.source for d in ds.destinations)
    )


def run_request(request: PackageRequest) -> list[PackageAssembleResult]:
    org_md = product_metadata.load()
    datasets = request_datasets(request, org_md)
    assert datasets, (
        f"No datasets of {request.product} have a '{request.source}' destination to "
        "package from"
    )
    results = []
    for dataset in datasets:
        version = request.version or product_metadata.current_version(
            org_md, request.product, dataset, request.source
        )
        assert version, f"No current_version found for {request.product}.{dataset}"
        logger.info(f"Packaging {request.product}.{dataset} at {version}")
        results.append(
            package_dataset(
                product=request.product,
                dataset=dataset,
                version=version,
                source_id=request.source,
                validate_dataset_files=request.validate_dataset_files,
            )
        )
    return results

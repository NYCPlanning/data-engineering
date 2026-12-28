from pathlib import Path

import dcpy.product_metadata.models.metadata.product as md
from dcpy.connectors.ingest_datastore import DatasetType
from dcpy.lifecycle import config, data_loader, destination_files, package_layout
from dcpy.lifecycle import product_metadata as org_metadata_loader
from dcpy.lifecycle.builds.models import InputDataset, InputDatasetDestination
from dcpy.lifecycle.models import PackageAssembleResult
from dcpy.lifecycle.package import validate
from dcpy.product_metadata.writers.oti_xlsx import xlsx_writer
from dcpy.utils.logging import logger

STAGE = "package.assemble"
ASSEMBLY_DIR = config.local_data_path_for_stage("package.assemble")


def make_package_folder(path: Path):
    logger.info(f"Making package folders at: {path}")
    path.mkdir(exist_ok=True, parents=True)
    (path / package_layout.ATTACHMENTS).mkdir(exist_ok=True)
    (path / package_layout.DATASET_FILES).mkdir(exist_ok=True)


def pull_destination_files(
    product: str,
    dataset: str,
    source_id: str,
    version: str,
    destination_path: Path,
    metadata_only: bool = False,
):
    """Pull all files for a given destination into a package at `destination_path`, each at
    its product-metadata filename (dcpy.lifecycle.package_layout). A file the destination
    serves inside another (a zip) is taken out of it (dcpy.lifecycle.destination_files)."""

    org_md = org_metadata_loader.load(version=version)
    product_metadata = org_md.product(product).dataset(dataset)
    dest = product_metadata.get_destination(source_id)

    logger.info(f"Pulling package from {source_id}")
    make_package_folder(destination_path)
    product_metadata.write_to_yaml(destination_path / package_layout.PACKAGED_METADATA)

    logger.info(f"Pulling file ids: {[f.id for f in dest.files]}")
    ds_id = f"{product}.{dataset}"
    with destination_files.Pulled() as pulled:
        for f in dest.files:
            md_file = product_metadata.get_file_and_overrides(f.id).file
            if metadata_only and not md_file.is_metadata:
                continue
            out_path = destination_path / package_layout.default_path(md_file)
            try:
                connector_args = destination_files.connector_args(f)
                ds = InputDataset(
                    id=f.custom.get(destination_files.KEY, ds_id),
                    version=version,
                    source=dest.type,
                    file_type=DatasetType.other,  # We don't yet put file_types in product-metadata files.
                    destination=InputDatasetDestination.file,
                    custom=connector_args,
                )

                def pull(path: Path, ds=ds) -> Path:
                    return data_loader.pull_dataset(ds, STAGE, dest_dir_override=path)

                if destination_files.is_contained(f):
                    served = pulled.get(ds.id, connector_args, pull)
                    destination_files.extract(f, served, out_path)
                else:
                    pull(out_path)
            except Exception as e:
                raise Exception(
                    f"Assembly error Retrieving file {f.id} for {ds_id}: {e}"
                )


def _excel_data_dictionaries(dataset_metadata: md.Metadata) -> list[md.File]:
    return [
        f.file
        for f in dataset_metadata.files
        if f.file.type == xlsx_writer.EXCEL_DATA_DICT_METADATA_FILE_TYPE
    ]


def generated_files(dataset_metadata: md.Metadata) -> set[str]:
    """Files assembling generates rather than pulls, relative to the package (the OTI data
    dictionaries). They're made from the dataset's metadata, packaged beside them."""
    return {
        f"attachments/{f.filename}" for f in _excel_data_dictionaries(dataset_metadata)
    }


def assemble_dataset_package(
    *,
    product: str,
    dataset: str,
    version: str,
    source_id: str,
    path_override: Path | None = None,
    metadata_only: bool = False,
    validate_dataset_files: bool = False,
) -> PackageAssembleResult:
    def assemble_result(**remaining_kwargs) -> PackageAssembleResult:
        return PackageAssembleResult(
            product=product,
            dataset=dataset,
            version=version,
            source_id=source_id,
            **remaining_kwargs,
        )

    org_md = org_metadata_loader.load(version=version)
    dataset_metadata = org_md.product(product).dataset(dataset)

    package_path = (
        (path_override or config.local_data_path_for_stage(STAGE))
        / product
        / dataset
        / version
    )

    try:
        pull_destination_files(
            product,
            dataset,
            source_id,
            version,
            metadata_only=metadata_only,
            destination_path=package_path,
        )
    except Exception as e:
        return assemble_result(
            success=False,
            result_summary="Failed to pull destination files",
            result_details=str(e),
        )

    if validate_dataset_files:
        validation_result = validate.validate(package_path, dataset_metadata)
        if validation_result.has_errors():
            return assemble_result(
                success=False,
                result_summary="Pulled dataset had validation errors.",
                package_path=package_path,
                validation_errors=validation_result.get_errors_list(),
            )

    for f in _excel_data_dictionaries(dataset_metadata):
        # this should eventually be generalized into something that will
        # generate all required missing files, or just running through a list of
        # packaging steps. But for now, it's just the OTI files.
        logger.info(f"Generating OTI XLSX for file {f.filename}")
        # MOVE ME
        xlsx_writer.write_xlsx(
            org_md=org_md,
            product=product,
            dataset=dataset,
            output_path=package_path / "attachments" / f.filename,
        )
    return assemble_result(
        success=True,
        package_path=package_path,
    )

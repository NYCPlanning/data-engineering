"""Ingest, one stage at a time, for a launch request: plan, extract, transform.

Each stage is its own call, so an orchestrator can run them as separate steps, in separate
processes. A stage's output is a location (dcpy.lifecycle.ingest.locations: an ingest datastore,
by registry name, and `{id}/{version}/`): a stage takes the receipts before it, pulls what it
reads, ends by pushing its own output, and returns a receipt naming the location it wrote.

    planned = run.plan(IngestRequest(template="dpr_parksproperties", push=True))
    extracted = run.extract(planned)                 # raw: {template}/{run timestamp}/
    transformed = run.transform(planned, extracted)  # datasets: {dataset}/{version}/, each

or all three: `run.ingest(request)`.

- **plan** resolves the template (its version, the source's {{ version }}) and writes nothing.
  When the request pushes a version every dataset has archived already (without `overwrite`),
  that's the run's outcome: its receipt names the archived locations, and extract and transform
  have nothing to do (empty locations). A version outside a dataset's declared scheme fails here,
  before downloading.
- **extract** downloads the source and pushes the file to the raw store
  (DCPY_INGEST_RAW_CONNECTOR), its receipt, the datasource's config.json, beside it. A child
  template (`depends_on`) reads its parents from the datasets store.
- **transform** pulls the raw file, converts each dataset to parquet and runs its processing
  steps, then pushes each to the datasets store (DCPY_INGEST_DATASETS_CONNECTOR), its receipt,
  the dataset's config.json, beside it. A version archived already with the same data is left
  alone; with different data it raises FileExistsError, unless the request overwrites. What it
  pushed is announced (events.DatasetsArchived), which the version catalog writes through.

A request that doesn't push (`push` off) archives nothing: each stage leaves its output in its
own folder on this machine, and its location names that folder. Each stage works in a new folder
of its own under the lifecycle data dir (`ingest/staging/`), read when the stage runs, so under
an orchestrator it's the run's.
"""

import uuid
from pathlib import Path

from pydantic import BaseModel

from dcpy.connectors.registry import Pull
from dcpy.lifecycle import config, connectivity, dataset_versions, events
from dcpy.lifecycle.ingest.connectors import get_processed_datastore_connector
from dcpy.lifecycle.ingest.locations import RECEIPT, ArchiveLocation
from dcpy.lifecycle.ingest.models import (
    ArchivedDataSource,
    IngestedDataset,
    ResolvedDataSource,
    ResolvedDownstreamDataset,
    Transformation,
)
from dcpy.lifecycle.launch import IngestRequest
from dcpy.utils import metadata
from dcpy.utils.logging import logger

from . import dependencies, locations, validate
from . import extract as extract_source
from . import plan as plan_definition
from . import transform as transforms

LIFECYCLE_STAGE = "ingest"
STAGING_FOLDER = "staging"
ALREADY_ARCHIVED = "already archived"


### Receipts: what each stage returns, naming the location it wrote
class Planned(BaseModel, extra="forbid"):
    request: IngestRequest
    definition: ResolvedDataSource  # the template, resolved
    # Only these of the template's datasets (the CLI's --datasets); None: all of them.
    datasets: list[str] | None = None
    # Each dataset's declared version scheme (dataset_versions.read_declared_schemes).
    version_schemes: dict[str, str | None] = {}
    # A child template (`depends_on`): its source reads its parents from the datasets store.
    reads_archive: bool = False
    # Each dataset's version, archived already: the run has nothing to do.
    archived: dict[str, ArchiveLocation] = {}

    @property
    def template(self) -> str:
        return self.request.template

    @property
    def version(self) -> str | None:
        return self.definition.version

    @property
    def already_archived(self) -> bool:
        return bool(self.archived)


class Extracted(BaseModel, extra="forbid"):
    location: (
        ArchiveLocation  # the raw file and its config.json; empty if archived already
    )
    datasource: ArchivedDataSource | None = None  # its config.json
    note: str = ""  # why it's empty


class Transformed(BaseModel, extra="forbid"):
    raw: ArchiveLocation  # what it transformed
    # Each dataset's output, by id; when archived already, the archived versions.
    datasets: dict[str, ArchiveLocation] = {}
    ingested: list[
        IngestedDataset
    ] = []  # their config.json, as this run processed them
    archived: list[ArchiveLocation] = []  # what this run pushed
    note: str = ""

    @property
    def already_archived(self) -> bool:
        return self.note == ALREADY_ARCHIVED


def staging_dir(stage: str) -> Path:
    """A new folder for one stage's work, under the lifecycle data dir as it is now (under an
    orchestrator, the run's). Never shared, so runs at the same time don't collide."""
    root = config.local_data_path_for_stage(LIFECYCLE_STAGE) / STAGING_FOLDER
    path = root / f"{stage}-{uuid.uuid4().hex}"
    path.mkdir(parents=True)
    logger.info(f"Staging {stage} in {path}")
    return path


def _raw_connector() -> str:
    return config.connector_name(LIFECYCLE_STAGE, "default_raw_connector")


def _datasets_connector() -> str:
    return config.connector_name(LIFECYCLE_STAGE, "default_datasets_connector")


### Plan
def plan(
    request: IngestRequest,
    *,
    definition_dir: Path | None = None,
    local_file_path: Path | None = None,
    datasets: list[str] | None = None,
) -> Planned:
    """Resolve the request's template. `definition_dir` (default: TEMPLATE_DIR),
    `local_file_path` (a file to read instead of the template's source) and `datasets` (only
    these of its datasets) are the CLI's."""
    definition_dir = definition_dir or connectivity.template_directory()
    validate.validate_definition(request.template, definition_dir)
    definition = plan_definition.resolve_definition(
        request.template,
        version=request.version,
        source_version=request.source_version,
        definition_dir=definition_dir,
        local_file_path=local_file_path,
    )
    declared = dataset_versions.read_declared_schemes(definition_dir)
    planned = Planned(
        request=request,
        definition=definition,
        datasets=datasets or None,
        version_schemes={ds.id: declared.get(ds.id) for ds in definition.datasets},
        reads_archive=bool(
            dependencies.depends_on(definition_dir / f"{request.template}.yml")
        ),
    )
    if request.push and definition.version:
        # Before extracting: a version outside the template's declared scheme won't archive.
        for ds in definition.datasets:
            validate.validate_version_scheme(
                ds.id, definition.version, planned.version_schemes.get(ds.id)
            )
        if not request.overwrite and (archived := _archived(planned)):
            logger.info(
                f"{request.template} {definition.version} is already archived; "
                "skipping the download"
            )
            return planned.model_copy(update={"archived": archived})
    return planned


def _archived(planned: Planned) -> dict[str, ArchiveLocation]:
    """Each dataset the run would archive, at the resolved version, when every one has it
    already; else nothing."""
    if not planned.version:
        return {}
    found = {
        ds.id: locations.archive(_datasets_connector(), ds.id, planned.version)
        for ds in planned.definition.datasets
        if ds.id and (not planned.datasets or ds.id in planned.datasets)
    }
    if found and all(locations.exists(location) for location in found.values()):
        return found
    return {}


### Extract
def extract(planned: Planned, *, source_connector: Pull | None = None) -> Extracted:
    """Download the template's source and push it to the raw store, with its config.json.
    `source_connector`: the connector to read the source with, instead of the one its type
    names."""
    if planned.already_archived:
        return Extracted(
            location=locations.empty(planned.template), note=ALREADY_ARCHIVED
        )
    run_details = metadata.get_run_details()
    folder = staging_dir("extract")
    if source_connector is None and planned.reads_archive:
        # A child reads its parents from the store ingest archives to (see dependencies).
        source_connector = get_processed_datastore_connector()
    datasource = extract_source.extract_source(
        planned.definition, run_details, folder, source_connector
    )
    datasource.dump_json(folder / RECEIPT)
    version = datasource.timestamp.isoformat()
    if planned.request.push:
        location = locations.push(
            locations.archive(_raw_connector(), datasource.id, version),
            folder,
            datasource.raw_filename,
            datasource,
        )
    else:
        location = locations.local(folder, datasource.id, version)
    logger.info(f"Extracted {datasource.raw_filename}: {location}")
    return Extracted(location=location, datasource=datasource)


### Transform
def transform(
    planned: Planned,
    extracted: Extracted,
    *,
    run_details: metadata.RunDetails | None = None,
) -> Transformed:
    """Pull the raw file, process each dataset, and push each to the datasets store, with its
    config.json. `run_details`: the transformation's, default the extract's."""
    if extracted.location.empty:
        return Transformed(
            raw=extracted.location, datasets=planned.archived, note=extracted.note
        )
    raw_folder = locations.pull(extracted.location)
    datasource = ArchivedDataSource.from_path(raw_folder / RECEIPT)
    run_details = run_details or datasource.run_details
    folder = staging_dir("transform")
    # Read from this stage's own folder: reading can unpack beside the file, and a pulled
    # folder is read-only.
    raw_file = folder / datasource.raw_filename
    _link(raw_folder / datasource.raw_filename, raw_file)

    version = (
        datasource.version
        or extract_source.determine_version_from_extracted_file(raw_file, datasource)
        or run_details.timestamp.strftime("%Y%m%d")
    )
    ingested = [
        _ingest_dataset(
            dataset,
            datasource,
            raw_file,
            folder / dataset.id,
            version=version,
            mode=planned.request.mode,
            output_csv=planned.request.output_csv,
            run_details=run_details,
        )
        for dataset in _datasets(datasource, planned.datasets)
    ]
    if not planned.request.push:
        return Transformed(
            raw=extracted.location,
            datasets={
                ds.id: locations.local(folder / ds.id, ds.id, ds.version)
                for ds in ingested
            },
            ingested=ingested,
        )
    archived = _archive(ingested, folder, planned)
    return Transformed(
        raw=extracted.location,
        datasets={
            ds.id: locations.archive(_datasets_connector(), ds.id, ds.version)
            for ds in ingested
        },
        ingested=ingested,
        archived=archived,
    )


def _link(source: Path, target: Path) -> None:
    """`source` (a file or folder) at `target`, hard-linked where it can be."""
    from dcpy.lifecycle.stores.connectors import link_tree

    if source.is_dir():
        link_tree(source, target)
    else:
        link_tree(source.parent, target.parent, only={source.name})


def _datasets(
    datasource: ArchivedDataSource, datasets_filter: list[str] | None
) -> list[ResolvedDownstreamDataset]:
    datasets = datasource.datasets
    if datasets_filter:
        dataset_ids = {ds.id for ds in datasets}
        if not set(datasets_filter).issubset(dataset_ids):
            raise ValueError(
                f"Declared dataset(s) {set(datasets_filter).difference(dataset_ids)} not found in datasource details. Found dataset(s): {dataset_ids}"
            )
        datasets = [ds for ds in datasets if ds.id in datasets_filter]
    return datasets


def _ingest_dataset(
    dataset: ResolvedDownstreamDataset,
    datasource: ArchivedDataSource,
    raw_file: Path,
    folder: Path,
    *,
    version: str,
    mode: str | None,
    output_csv: bool,
    run_details: metadata.RunDetails,
) -> IngestedDataset:
    """One dataset, processed into `folder`, its config.json beside it."""
    logger.info(f"Transforming dataset {dataset.id}")
    folder.mkdir()
    ingested = IngestedDataset(
        id=dataset.id,
        version=version,
        crs=dataset.target_crs,
        attributes=dataset.attributes,
        source=datasource.details,
        transformation=_transform_dataset(
            dataset,
            raw_file,
            folder,
            mode=mode,
            run_details=run_details,
            output_csv=output_csv,
        ),
        columns=dataset.columns,
    )
    ingested.dump_json(folder / RECEIPT)
    return ingested


def _transform_dataset(
    transformation: ResolvedDownstreamDataset,
    raw_file: Path,
    folder: Path,
    *,
    mode: str | None,
    run_details: metadata.RunDetails,
    output_csv: bool,
) -> Transformation:
    """Convert the raw file to parquet and run the dataset's processing steps."""
    ds_id = transformation.id or ""  # todo
    init_parquet = "_init.parquet"
    transforms.to_parquet(
        transformation.file_format,
        raw_file,
        dir=folder,
        output_filename=init_parquet,
    )
    processing_steps = transforms.determine_processing_steps(
        transformation.processing_steps, target_crs=transformation.target_crs, mode=mode
    )
    processing_steps_summaries = transforms.process(
        ds_id,
        processing_steps,
        transformation.columns,
        folder / init_parquet,
        folder / f"{ds_id}.parquet",
        output_csv=output_csv,
    )
    return Transformation(
        target_crs=transformation.target_crs,
        file_format=transformation.file_format,
        processing_steps=processing_steps,
        processing_mode=mode,
        processing_steps_summaries=processing_steps_summaries,
        run_details=run_details,
    )


def _archive(
    datasets: list[IngestedDataset], folder: Path, planned: Planned
) -> list[ArchiveLocation]:
    """Push each dataset in `folder/{id}/` to the datasets store. Returns what it pushed: a
    version archived already with the same data is skipped, one with different data raises,
    unless the request overwrites."""
    for dataset in datasets:
        validate.validate_version_scheme(
            dataset.id, dataset.version, planned.version_schemes.get(dataset.id)
        )
    overwrite = planned.request.overwrite
    connector = _datasets_connector()
    archived: list[ArchiveLocation] = []
    for dataset in datasets:
        location = locations.archive(connector, dataset.id, dataset.version)
        dataset_folder = folder / dataset.id
        if not overwrite and locations.exists(location):
            validate.validate_data_against_existing_version(
                dataset.id, dataset.version, dataset_folder / dataset.filename
            )
            logger.info(f"Skipping archival: {location} has the same data")
            continue
        archived.append(
            locations.push(
                location, dataset_folder, dataset.filename, dataset, overwrite=overwrite
            )
        )

    if archived:
        events.emit(
            events.DatasetsArchived(
                store=connector,
                datasets=tuple(
                    events.ArchivedVersion(a.id, a.version) for a in archived
                ),
            )
        )
    return archived


### All three
def ingest(
    request: IngestRequest,
    *,
    definition_dir: Path | None = None,
    local_file_path: Path | None = None,
    datasets: list[str] | None = None,
) -> Transformed:
    """Plan, extract and transform the request, one after the other."""
    planned = plan(
        request,
        definition_dir=definition_dir,
        local_file_path=local_file_path,
        datasets=datasets,
    )
    return transform(planned, extract(planned))


def process_archived_datasource(
    request: IngestRequest,
    *,
    timestamp: str | None = None,
    datasets: list[str] | None = None,
    definition_dir: Path | None = None,
) -> Transformed:
    """Transform a raw archive of the request's template again: the one at `timestamp`, or
    else the most recently archived. Its version is the archive's, not the request's."""
    connector = _raw_connector()
    timestamp = timestamp or locations.datastore(connector).get_latest_version(
        request.template
    )
    raw = locations.archive(connector, request.template, timestamp)
    datasource = ArchivedDataSource.from_path(locations.pull(raw) / RECEIPT)
    declared = dataset_versions.read_declared_schemes(
        definition_dir or connectivity.template_directory()
    )
    planned = Planned(
        request=request,
        definition=ResolvedDataSource(
            id=datasource.id,
            version=datasource.version,
            attributes=datasource.attributes,
            source=datasource.source,
            datasets=datasource.datasets,
        ),
        datasets=datasets or None,
        version_schemes={ds.id: declared.get(ds.id) for ds in datasource.datasets},
    )
    return transform(
        planned,
        Extracted(location=raw, datasource=datasource),
        run_details=metadata.get_run_details(),
    )

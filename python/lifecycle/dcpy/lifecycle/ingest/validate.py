from pathlib import Path
from tempfile import TemporaryDirectory

import geopandas as gpd
import pandas as pd
from pydantic import ValidationError

from dcpy.data import compare
from dcpy.geospatial import parquet
from dcpy.lifecycle import versions
from dcpy.lifecycle.ingest import connectors, dependencies, plan, transform
from dcpy.lifecycle.ingest.models import (
    ProcessingStep,
    ResolvedDataSource,
    Source,
)
from dcpy.utils import introspect
from dcpy.utils.logging import logger


def find_source_validation_errors(source: Source) -> dict:
    violations: dict = {}
    source_connectors = connectors.get_source_connectors()
    if source.type not in source_connectors:
        violations["invalid source type"] = (
            f"Connector with id '{source.type}' not registered"
        )
        return violations
    connector = source_connectors[source.type]
    func = connector._pull if "_pull" in dir(connector) else connector.pull  # type: ignore
    kwarg_violations = introspect.validate_kwargs(
        func,
        source.model_dump(),
        ignore_args=["type", "destination_path", "version"],
        strict_enums=False,
    )
    if kwarg_violations:
        violations["invalid arguments"] = kwarg_violations
    return violations


def _validate_pd_df_func(
    function_name: str, *, geo=False, **kwargs
) -> str | dict[str, str]:
    parts = function_name.split(".")
    if geo:
        func = gpd.GeoDataFrame()
        func_str = "gpd.GeoDataFrame"
    else:
        func = pd.DataFrame()
        func_str = "pd.DataFrame"
    for part in parts:
        if part not in func.__dir__():
            return f"'{func_str}' has no attribute '{part}'"
        func = func.__getattribute__(part)
        func_str += f".{part}"
    return introspect.validate_kwargs(func, kwargs)  # type: ignore


def _validate_pd_series_func(
    *, function_name: str, column_name: str = "", geo=False, **kwargs
) -> str | dict[str, str]:
    parts = function_name.split(".")
    if geo:
        func = gpd.GeoSeries()
        func_str = "gpd.GeoSeries"
    else:
        func = pd.Series()
        func_str = "pd.Series"
    for part in parts:
        if part not in func.__dir__():
            return f"'{func_str}' has no attribute '{part}'"
        func = func.__getattribute__(part)
        func_str += f".{part}"
    return introspect.validate_kwargs(func, kwargs)  # type: ignore


def find_processing_step_validation_errors(
    dataset_id: str, processing_steps: list[ProcessingStep]
) -> dict:
    """
    Given config of ingest dataset, validates that defined processing steps
    exist and that appropriate arguments are supplied. Returns a dictionary of violations
    """
    violations: dict[str, str | dict[str, str]] = {}
    processor = transform.ProcessingFunctions(dataset_id)
    for step in processing_steps:
        if step.name not in processor.__dir__():
            violations[step.name] = "Function not found"
        else:
            func = getattr(processor, step.name)

            # assume that function takes args "self, df"
            kw_error = introspect.validate_kwargs(
                func, step.args, raise_error=False, ignore_args=["self", "df"]
            )
            if kw_error:
                violations[step.name] = kw_error

            # extra validation needed
            elif step.name == "pd_series_func":
                series_error = _validate_pd_series_func(**step.args)
                if series_error:
                    violations[step.name] = series_error

    return violations


def find_definition_validation_errors(definition: ResolvedDataSource) -> dict:
    """Validate a single template object."""
    violations = {}

    source_violations = find_source_validation_errors(definition.source)
    if source_violations:
        violations["source"] = source_violations

    invalid_processing_steps = {}
    for d in definition.datasets:
        errors = find_processing_step_validation_errors(
            d.id,
            d.processing_steps,
        )
        if errors:
            invalid_processing_steps[d.id] = errors

    if invalid_processing_steps:
        violations["processing steps"] = invalid_processing_steps

    return violations


def find_definition_file_validation_errors(
    ds_id: str, definition_dir: Path
) -> dict[str, str]:
    """Validate a single definition file."""
    logger.debug(f"Validating definition of '{ds_id}'")
    try:
        definition = plan.resolve_definition(
            ds_id, version="version", definition_dir=definition_dir
        )
        violations = find_definition_validation_errors(definition)
        if schedule_error := find_version_schedule_error(
            definition_dir / f"{ds_id}.yml"
        ):
            violations["version_schedule"] = schedule_error
        if scheme_error := find_version_scheme_error(definition_dir / f"{ds_id}.yml"):
            violations["version_scheme"] = scheme_error
        return violations
    except (ValidationError, ValueError) as e:
        return {"malformatted yml": str(e)}


def find_version_schedule_error(definition_path: Path) -> str | None:
    """A template on a version schedule is run with the schedule's versions, so it has to take
    one: without a {{ version }} placeholder the version would come from the source instead."""
    template = plan.read_definition_file(definition_path, version="version")
    if template.version_schedule and "version" not in plan.get_jinja_vars(
        definition_path.read_text()
    ):
        return (
            f"version_schedule '{template.version_schedule}' needs a {{{{ version }}}} "
            "placeholder in the template"
        )
    return None


def find_version_scheme_error(definition_path: Path) -> str | None:
    """A template's `version_scheme` has to name a registered scheme."""
    template = plan.read_definition_file(definition_path, version="version")
    if template.version_scheme is None:
        return None
    try:
        versions.registered_scheme(template.version_scheme)
    except ValueError as e:
        return str(e)
    return None


def validate_version_scheme(dataset_id: str, version: str, scheme: str | None) -> None:
    """Refuse to archive `version` of `dataset_id` when its template declares a scheme the
    version isn't in."""
    if scheme is None:
        return
    if versions.registered_scheme(scheme).try_parse(version) is None:
        raise ValueError(
            f"Version {version!r} of {dataset_id} isn't a {scheme} version, and its ingest "
            f"template declares version_scheme: {scheme}. Run it with a {scheme} version "
            "(--version), or change the template's version_scheme."
        )


def validate_definition(ds_id: str, definition_dir: Path) -> None:
    errors = find_definition_file_validation_errors(ds_id, definition_dir)
    if errors:
        raise ValueError(errors)


def find_definition_folder_validation_errors(
    folder_path: Path,
) -> dict[str, dict[str, str]]:
    """Validate all definition files in a folder and return a list of error messages."""
    if not folder_path.exists():
        raise FileNotFoundError(f"Definition directory '{folder_path}' doesn't exist.")

    errors = {}
    for file_path in folder_path.glob("*"):
        if not file_path.is_file():
            continue
        file_errors = find_definition_file_validation_errors(
            file_path.stem, folder_path
        )
        if file_errors:
            errors[file_path.name] = file_errors

    # Between templates: depends_on names known datasets, no cycles, one version scheme.
    for template, why in dependencies.load(folder_path).errors.items():
        errors.setdefault(f"{template}.yml", {})["depends_on"] = why

    return errors


def validate_data_against_existing_version(
    ds: str, version: str, filepath: Path
) -> None:
    """
    This function is called after a dataset has been processed, just before archival
    It's called in the case that the version of the dataset in the config (either provided or calculated)
    already exists

    The last archived dataset with the same version is pulled in by pandas and compared to what was just processed
    If they differ, an error is raised. A library-era archive can't be compared at all,
    which also raises: replacing one is deliberate, via --overwrite.
    """
    processed_datastore = connectors.get_processed_datastore_connector()
    if not processed_datastore._is_library(ds, version):
        with TemporaryDirectory() as tmp:
            existing_file = processed_datastore.pull_versioned(ds, version, Path(tmp))[
                "path"
            ]
            new = parquet.read_df(filepath)
            existing = parquet.read_df(existing_file)
            if compare.dataframes_match(new, existing):
                logger.info(
                    f"Dataset id='{ds}' version='{version}' already exists and matches newly processed data"
                )
            else:
                raise FileExistsError(
                    f"Archived dataset id='{ds}' version='{version}' already exists and has different data."
                )

    # A library-era archive can't be compared to ingest output: the two pipelines
    # legitimately differ. That makes this unknown state, not a match, so it needs a
    # person rather than a silent skip that leaves the version un-updated.
    else:
        raise FileExistsError(
            f"Archived dataset id='{ds}' version='{version}' was archived by dcpy.library, "
            "so it cannot be compared against newly processed data. Re-run with --overwrite "
            "to replace it."
        )

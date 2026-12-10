from pathlib import Path

import jinja2
import yaml
from jinja2 import meta

from dcpy.lifecycle.ingest.connectors import get_source_connectors
from dcpy.lifecycle.ingest.models import (
    DatasetDefinition,
    DataSourceDefinition,
    IngestDefinition,
    ResolvedDataSource,
    ResolvedDownstreamDataset,
    Source,
)
from dcpy.utils.collections import deep_merge_dict
from dcpy.utils.logging import logger


def get_jinja_vars(s: str) -> set[str]:
    """Get all variables expected in a jinja definition string"""
    env = jinja2.Environment()
    parsed_content = env.parse(s)
    return meta.find_undeclared_variables(parsed_content)


def read_definition_file(
    filepath: Path, version: str | None = None
) -> DatasetDefinition | DataSourceDefinition:
    """
    Given _id id, read yml definition in definition_dir of given dataset
    and insert version as jinja var if provided.
    """
    with open(filepath, "r") as f:
        definition_string = f.read()
    vars = get_jinja_vars(definition_string)
    if vars == {"version"}:
        definition_string = jinja2.Template(definition_string).render(version=version)
    elif vars:
        raise ValueError(
            f"'version' is only suppored jinja var. Vars in definition: {vars}"
        )
    definition_yml = yaml.safe_load(definition_string)
    return IngestDefinition.validate_python(definition_yml)


def get_version(source: Source) -> str | None:
    connector = get_source_connectors()[source.type]
    return (
        connector.get_latest_version(**source.model_dump())
        if "get_latest_version" in connector.__dir__()
        else None
    )


def resolve_definition(
    dataset_id: str,
    version: str | None = None,
    *,
    source_version: str | None = None,
    definition_dir: Path,
    local_file_path: Path | None = None,
) -> ResolvedDataSource:
    """Generate ResolvedDataSource object based on definition file.

    `version` is the version archived under. `source_version` fills the template's
    {{ version }} placeholder when the source names the version differently (Bytes' `2026d` for
    our `26d`); it defaults to `version`, and `version` to it. With neither, the source's
    connector reports the version, when it can."""
    definition_filepath = definition_dir / f"{dataset_id}.yml"

    logger.info(f"Reading definition from {definition_filepath}")
    source_version = source_version or version
    definition = read_definition_file(definition_filepath, version=source_version)

    source = (
        Source(type="local_file", key=str(local_file_path))
        if local_file_path
        else definition.source
    )
    version = version or source_version or get_version(source)
    source_version = source_version or version
    definition = read_definition_file(definition_filepath, version=source_version)

    match definition:
        case DatasetDefinition():
            args = definition.ingestion.model_dump()
            args.pop("source")
            downstream_datasets = [
                ResolvedDownstreamDataset(
                    id=definition.id,
                    attributes=definition.attributes,
                    **args,
                )
            ]
        case DataSourceDefinition():
            downstream_datasets = [
                ResolvedDownstreamDataset(
                    **deep_merge_dict(
                        definition.dataset_defaults.model_dump(),
                        d.model_dump(exclude_defaults=True, exclude_none=True),
                    )
                )
                for d in definition.datasets
            ]

        case _:
            raise Exception("Unknown definition format")

    return ResolvedDataSource(
        id=definition.id,
        version=version,
        attributes=definition.attributes,
        source=source,
        datasets=downstream_datasets,
    )

from __future__ import annotations

from datetime import date, datetime
from enum import StrEnum
from pathlib import Path
from typing import Any, ClassVar

import pandas as pd
from pydantic import (
    AliasChoices,
    BaseModel,
    Field,
    field_validator,
    model_serializer,
    model_validator,
)
from typing_extensions import Self

from dcpy.connectors.ingest_datastore import DatasetType
from dcpy.lifecycle import versions
from dcpy.lifecycle.approvals import Approval
from dcpy.lifecycle.stores import models as recipes


class RecipeInputsVersionStrategy(StrEnum):
    """How planning fills in an input with no version. Unset, it's find_freshest."""

    find_freshest = "find_freshest"
    copy_freshest_release = "copy_freshest_release"


ERROR_LATEST_INPUT_VERSION = (
    "Recipe inputs can't ask for `latest` (the most recently archived version: re-archiving an "
    "older version makes it latest). Use `freshest` (the highest version), leave the version "
    "out, or pin one."
)
_RENAMED_STRATEGIES = {
    "find_latest": RecipeInputsVersionStrategy.find_freshest,
    "copy_latest_release": RecipeInputsVersionStrategy.copy_freshest_release,
}


class DataPreprocessor(BaseModel, extra="forbid"):
    module: str
    function: str


class InputDatasetDestination(StrEnum):
    postgres = "postgres"
    df = "df"
    file = "file"
    duckdb = "duckdb"


class InputDataset(BaseModel, extra="forbid"):
    id: str = Field(validation_alias=AliasChoices("id", "name"))
    version: str | None = None
    source: str | None = None
    file_type: DatasetType | None = None
    name: str | None = None
    version_env_var: str | None = None
    import_as: str | None = None
    preprocessor: DataPreprocessor | None = None
    destination: InputDatasetDestination | None = None
    load_engine: str | None = None
    archive_date: date | None = None
    url: str | None = None
    custom: dict = Field(default_factory=dict)

    @field_validator("version", mode="before")
    @classmethod
    def _no_latest(cls, version: Any) -> Any:
        if version == versions.LATEST:
            raise ValueError(ERROR_LATEST_INPUT_VERSION)
        return version

    @property
    def is_resolved(self):
        return self.version is not None and self.version != versions.FRESHEST

    @property
    def dataset(self):
        if self.version is None:
            raise ValueError(f"Dataset '{self.id}' requires version")

        return recipes.Dataset(
            id=self.id, version=self.version, file_type=self.file_type
        )


class InputDatasetDefaults(BaseModel):
    file_type: DatasetType | None = None
    source: str = "edm.recipes.datasets"
    preprocessor: DataPreprocessor | None = None
    destination: InputDatasetDestination = InputDatasetDestination.postgres
    load_engine: str = "pandas"


class RecipeInputs(BaseModel):
    missing_versions_strategy: RecipeInputsVersionStrategy | None = None

    @field_validator("missing_versions_strategy", mode="before")
    @classmethod
    def _renamed_strategy(cls, strategy: Any) -> Any:
        if strategy in _RENAMED_STRATEGIES:
            raise ValueError(
                f"missing_versions_strategy {strategy} is now "
                f"{_RENAMED_STRATEGIES[strategy]}: planning picks the freshest version "
                "(highest by version order), not the most recently archived."
            )
        return strategy

    datasets: list[InputDataset] = []
    dataset_defaults: InputDatasetDefaults | None = None


class ExportFormat(StrEnum):
    """TODO - resolve this with DatasetType?"""

    csv = "csv"
    parquet = "parquet"
    shapefile = "shp"
    gdb = "gdb"
    geopackage = "gpkg"
    geoparquet = "geoparquet"
    dat = "dat"


# Formats where entries sharing a filename are written as layers of one file.
LAYERED_EXPORT_FORMATS = {ExportFormat.gdb, ExportFormat.geopackage}


class ExportDataset(BaseModel, extra="forbid"):
    """Assumed to come from postgres for now"""

    name: str
    filename: str | None = None
    format: ExportFormat
    # Subfolder of dataset_files the file goes in (e.g. "district_gdb")
    group: str | None = None
    custom: dict | None = None

    @property
    def output_path(self) -> Path:
        """Path relative to dataset_files."""
        return Path(self.group or "") / self.output_filename

    @property
    def output_filename(self) -> str:
        if self.filename:
            return self.filename
        if self.format in (ExportFormat.shapefile, ExportFormat.gdb):
            default_ext = "zip"
        elif self.format == ExportFormat.geoparquet:
            default_ext = "parquet"
        else:
            default_ext = self.format.value
        return f"{self.name}.{default_ext}"

    @property
    def layer_name(self) -> str:
        return (self.custom or {}).get("layer", self.name)


class ExportGroup(BaseModel, extra="forbid"):
    """Options for a dataset_files subfolder named by ExportDataset.group."""

    # Ship the folder as <group>.zip instead of loose files (applied at upload, so QA
    # and the packaged output.zip still see the individual files)
    zip: bool = False


class BuildExports(BaseModel, extra="forbid"):
    groups: dict[str, ExportGroup] = {}
    output_folder: Path | None = None
    zip_name: str | None = None
    datasets: list[ExportDataset] = []
    # Parquet-first: gdb entries are exported as one (Geo)Parquet file per layer (plus a
    # manifest) instead of written straight to the FGDB; `builds export package` then
    # folds them into the FGDBs the entries name.
    package_from_parquet: bool = False
    # CRS stamped on exported GeoParquet whose geometry carries none (e.g. "EPSG:2263")
    crs: str | None = None
    # OpenFileGDB layer creation options for every gdb layer (e.g. one xy grid: XORIGIN,
    # YORIGIN, XYSCALE, XYTOLERANCE); an entry's custom.layer_options overrides per key
    gdb_layer_options: dict[str, str] = {}

    @model_validator(mode="after")
    def _check_filename_collisions(self) -> Self:
        """Fail at plan time, not after the build, when two entries would write the
        same file. Only layers of one gdb or gpkg may share a filename."""
        by_filename: dict[str, list[ExportDataset]] = {}
        for ds in self.datasets:
            by_filename.setdefault(str(ds.output_path), []).append(ds)

        errors = []
        for filename, entries in by_filename.items():
            formats = {ds.format for ds in entries}
            if len(formats) > 1:
                errors.append(
                    f"'{filename}' is written by more than one format: "
                    f"{sorted(f.value for f in formats)}"
                )
            elif formats <= LAYERED_EXPORT_FORMATS:
                layers = [ds.layer_name for ds in entries]
                duplicates = sorted({x for x in layers if layers.count(x) > 1})
                if duplicates:
                    errors.append(f"'{filename}' has duplicate layers: {duplicates}")
            elif len(entries) > 1:
                errors.append(
                    f"'{filename}' is written by {len(entries)} entries: "
                    f"{[ds.name for ds in entries]}"
                )
        if errors:
            raise ValueError(
                "Export filename collisions (set `filename` to disambiguate): "
                + "; ".join(errors)
            )
        return self


class Distribution(BaseModel, extra="forbid"):
    """Distribution configuration for publishing builds."""

    destination_ids: list[str] = []  # List of destination identifiers


class StageConfigValue(BaseModel, extra="forbid"):
    UNRESOLVABLE_ERROR: ClassVar[str] = (
        "Stage Conf Value requires either `value` or `value_from`"
    )

    name: str
    value: str | None = None
    value_from: dict[str, str] = {}

    @model_validator(mode="after")
    def check_resolvable(self) -> Self:
        if not self.value and not self.value_from:
            raise ValueError(self.UNRESOLVABLE_ERROR)
        return self


class CommandType(StrEnum):
    """Type of command execution."""

    shell = "shell"  # Execute as shell command
    python = "python"  # Import and execute as Python module


class BuildCommand(BaseModel, extra="forbid"):
    """A build command to execute during the build stage."""

    name: str
    run: str
    command_type: CommandType = CommandType.shell
    env: dict[str, str] = Field(default_factory=dict)  # Environment variables to set


class StageConfig(BaseModel, extra="forbid", arbitrary_types_allowed=True):
    destination: str | None = None
    destination_key: str | None = None
    connector_args: list[StageConfigValue] = []
    env: dict[str, str] = Field(
        default_factory=dict
    )  # Stage-level environment variables
    commands: list[BuildCommand] = []

    def get_connector_args_dict(self) -> dict[str, Any]:
        return {a.name: a.value for a in self.connector_args or []}


ConfigValue = bool | int | float | str


class ConfigType(StrEnum):
    bool = "bool"
    int = "int"
    float = "float"
    str = "str"
    choice = "choice"


def _is_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def config_value_matches(type_: ConfigType, value: Any) -> bool:
    """Whether `value` has the Python type a declaration of `type_` takes, strictly: a bool
    isn't an int and an int isn't a float. Choice options may be any scalar."""
    match type_:
        case ConfigType.bool:
            return isinstance(value, bool)
        case ConfigType.int:
            return _is_int(value)
        case ConfigType.float:
            return isinstance(value, float)
        case ConfigType.str:
            return isinstance(value, str)
        case ConfigType.choice:
            return isinstance(value, (bool, int, float, str))


class ConfigDeclaration(BaseModel, extra="forbid"):
    """One key of a recipe's `config:` section: a flag a build can override."""

    type: ConfigType
    default: ConfigValue
    description: str  # one line: forms show it beside the control
    options: list[ConfigValue] | None = None  # choice only

    @model_validator(mode="after")
    def _check(self) -> Self:
        description = self.description.strip()
        if not description or "\n" in description:
            raise ValueError("description must be one non-empty line")
        if self.type == ConfigType.choice:
            if not self.options:
                raise ValueError("a choice needs `options`")
            if not self.allows(self.default):
                raise ValueError(
                    f"default {self.default!r} isn't one of the options {self.options}"
                )
        else:
            if self.options is not None:
                raise ValueError(f"`options` is for choice, not {self.type}")
            # Strict for the default: a float's is written 1.0, as dbt_project.yml has it.
            if not config_value_matches(self.type, self.default):
                raise ValueError(
                    f"default {self.default!r} isn't a {self.type} "
                    f"(it's a {type(self.default).__name__})"
                )
        return self

    def allows(self, value: Any) -> bool:
        """Whether an override may take `value`. A float also takes an int (JSON writes 2.0
        as 2); `coerce` makes it a float."""
        if self.type == ConfigType.choice:
            return any(
                type(value) is type(option) and value == option
                for option in self.options or []
            )
        if self.type == ConfigType.float and _is_int(value):
            return True
        return config_value_matches(self.type, value)

    def coerce(self, value: Any) -> Any:
        """An allowed override as the declared type (an int given for a float, as a float)."""
        if self.type == ConfigType.float and _is_int(value):
            return float(value)
        return value


class Recipe(BaseModel, extra="forbid", arbitrary_types_allowed=True):
    name: str
    # Also the product's folder in edm-publishing: plan looks up published versions by it.
    product: str
    base_recipe: str | None = None
    version_type: versions.VersionSubType | None = None
    version_strategy: versions.VersionStrategy | None = None
    version: str | None = None
    branch: str | None = None  # Optional branch identifier for the build
    build_name: str | None = None  # Build identifier (e.g., branch name, partition key)
    env: dict[str, str] = Field(
        default_factory=dict
    )  # Recipe-level environment variables
    vars: dict[str, str] | None = Field(
        default=None,
        deprecated="'vars' field is deprecated. Use 'env' instead. Will be automatically migrated to 'env'.",
    )  # DEPRECATED: Use 'env' instead
    inputs: RecipeInputs = Field(default_factory=RecipeInputs)
    exports: BuildExports | None = None
    distribution: Distribution | None = None
    stage_config: dict[str, StageConfig] = {}
    custom: dict[str, Any] | None = None
    duckdb_filename: str | None = None  # default: {product}_{version}.duckdb
    # Build config: flags a build can override (dcpy.lifecycle.builds.recipe_config).
    config: dict[str, ConfigDeclaration] = {}
    # Set by planning: each declared key's value for this build, defaults plus overrides.
    resolved_config: dict[str, ConfigValue] | None = None
    # A product made elsewhere and handed over to us (e.g. MIH areas, drawn by GIS): its build
    # collects the files instead of running commands, and publishes them without a draft
    # (dcpy.lifecycle.builds.collect). Such a recipe has no inputs or stages.
    collect: bool = False

    @model_validator(mode="before")
    @classmethod
    def _drop_archived_acl(cls, data: Any) -> Any:
        # Lock files and build_metadata.json archived before ACLs were dropped carry
        # `acl`. Nothing is public any more, so it's ignored. Planning rejects it in a
        # product's own recipe (see plan.plan_recipe).
        if isinstance(data, dict) and "acl" in data:
            data = {k: v for k, v in data.items() if k != "acl"}
        return data

    @model_validator(mode="after")
    def migrate_vars_to_env(self):
        """Automatically migrate deprecated 'vars' field to 'env' field."""
        if self.vars:
            # Merge vars into env, with env taking precedence
            merged_env = {**self.vars, **self.env}
            self.env = merged_env
            # Clear vars after migration
            self.vars = None
        return self

    def is_resolved(self) -> bool:
        return (
            self.version is not None
            and (
                len(self.inputs.datasets) == 0
                or len([x for x in self.inputs.datasets if not x.is_resolved]) == 0
            )
            and not self.get_unresolved_stage_config_values()
        )

    def get_unresolved_stage_config_values(self) -> list[StageConfigValue]:
        unresolved = []
        for _, conf in self.stage_config.items():
            for conn_args in conf.connector_args or []:
                if conn_args.value_from and not conn_args.value:
                    unresolved.append(conn_args)
        return unresolved


class ImportedDataset(BaseModel, extra="forbid", arbitrary_types_allowed=True):
    id: str
    version: str
    file_type: DatasetType
    destination: str | pd.DataFrame | Path
    destination_type: InputDatasetDestination | None = None

    @staticmethod
    def from_input(
        ds: InputDataset, result: str | pd.DataFrame | Path
    ) -> ImportedDataset:
        assert ds.version, f"Version of {ds.id} not resolved"
        assert ds.file_type, f"File type of {ds.id} not resolved"
        return ImportedDataset(
            id=ds.id,
            version=ds.version,
            file_type=ds.file_type,
            destination=result,
            destination_type=ds.destination,
        )

    @model_serializer
    def _model_dump(self):
        return {
            "id": self.id,
            "version": self.version,
            "file_type": self.file_type,
            "destination_type": self.destination_type,
            "destination": self.destination
            if type(self.destination) is not pd.DataFrame
            else "dataframe",
        }


class LoadResult(BaseModel, extra="forbid"):
    name: str
    build_name: str
    datasets: dict[str, dict[str, ImportedDataset]]

    def get_dataset_versions(self, ds_name: str) -> list[str]:
        return list(self.datasets[ds_name].keys())

    def get_latest_version_str(self, ds_name: str) -> str:
        return self.get_dataset_versions(ds_name)[-1]

    def get_latest_version(self, ds_name: str) -> ImportedDataset:
        return self.datasets[ds_name][self.get_latest_version_str(ds_name)]


class EventType(StrEnum):
    BUILD = "build"
    PROMOTE_TO_DRAFT = "promote_to_draft"
    PUBLISH = "publish"


class EventLog(BaseModel, extra="forbid"):
    event: EventType
    product: str
    version: str
    path: str
    old_path: str | None
    timestamp: datetime
    runner_type: str
    runner: str
    custom_fields: dict = {}


class DbtNodeResult(BaseModel, extra="forbid"):
    """One dbt node (model, test, seed, ...) a build ran, from dbt's structured log."""

    unique_id: str
    resource_type: str | None = None
    status: str
    started_at: datetime | None = None
    finished_at: datetime | None = None
    seconds: float | None = None


class BuildMetadata(BaseModel, extra="forbid"):
    timestamp: datetime
    commit: str | None = None
    run_url: str | None = None
    version: str
    draft_revision_name: str | None = None
    # Set on a draft (and what's published from it): the build it was promoted from. None on a
    # build, and on drafts promoted before this was recorded.
    build_id: str | None = None
    recipe: Recipe
    load_result: LoadResult | None = None
    # Every dbt node the build's commands ran, in order (dcpy.lifecycle.builds.dbt_results).
    dbt_nodes: list[DbtNodeResult] | None = None
    # Set on a published version: the approval of the draft it was published from.
    approval: Approval | None = None

    def __init__(self, **data):
        if "version" not in data:
            recipe = data["recipe"]
            if recipe.version is not None:
                data["version"] = recipe.version
        super().__init__(**data)

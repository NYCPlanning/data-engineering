from __future__ import annotations

from datetime import date, datetime
from enum import StrEnum
from pathlib import Path, PurePosixPath
from typing import Any, ClassVar, Literal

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


class ExportTable(
    BaseModel, extra="forbid", populate_by_name=True, serialize_by_alias=True
):
    """A build table written to the build's parquet folder (`exports.tables`): GeoParquet
    when it has a geometry column, else Parquet. A plain string is a table kept by name."""

    table: str
    # The file's name: <as>.parquet (default: the table's name)
    as_: str | None = Field(default=None, alias="as")
    # Its geometry column; default: the table's one geometry column, if it has one
    geom_column: str | None = None
    # Keep one geometry family ("points" | "polygons" | "lines"), e.g. to split a table
    # of mixed geometry into files a shapefile or FGDB layer can hold
    geometry_type: str | None = None
    # SQL select list (default: every column), e.g. ["bbl::bigint AS bbl", "council"].
    # It has a geometry column only when geom_column names it.
    columns: list[str] | None = None
    # SQL WHERE (without the keyword): only the rows it keeps, e.g. one borough's
    where: str | None = None
    # SQL ORDER BY (without the keywords) for the file's row order
    order_by: str | None = None
    # The relation(s) holding the arcs (x0..y2) its linear geometry is re-curved from;
    # default: <table>_arcs, when the build has it (load_engine: curves)
    arcs: str | list[str] | None = None
    # Each column's type as the engine declares it (numeric(10, 0) as a decimal, varchar
    # widths, int sizes, NOT NULL), streamed: what a shapefile or FGDB packaged from it
    # needs to match an ogr2ogr export of the table. Default: through a GeoDataFrame.
    keep_types: bool = False

    @model_validator(mode="before")
    @classmethod
    def _from_name(cls, data: Any) -> Any:
        return {"table": data} if isinstance(data, str) else data

    @model_validator(mode="after")
    def _check(self) -> Self:
        if self.keep_types and self.geometry_type:
            raise ValueError(f"{self.table}: keep_types takes no geometry_type")
        return self

    @property
    def name(self) -> str:
        return self.as_ or self.table


class BuildExports(BaseModel, extra="forbid"):
    # Build tables written to the build's parquet/ folder: the package stage's inputs
    tables: list[ExportTable] = []
    groups: dict[str, ExportGroup] = {}
    output_folder: Path | None = None
    zip_name: str | None = None
    datasets: list[ExportDataset] = []
    # CRS stamped on exported GeoParquet whose geometry carries none (e.g. "EPSG:2263")
    crs: str | None = None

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
        names = [t.name for t in self.tables]
        duplicates = sorted({n for n in names if names.count(n) > 1})
        if duplicates:
            raise ValueError(
                f"exports.tables writes {duplicates} more than once (set `as`)"
            )
        return self


class PackageFormat(StrEnum):
    parquet = "parquet"
    shapefile = "shapefile"
    fgdb = "fgdb"
    csv = "csv"
    dat = "dat"
    # a file as the transform exported it, from the build's output folder
    copy = "copy"


# Formats that hold true curves: a curved input is re-curved from its arcs for them, and
# written from its linear parquet for every other format
CURVED_PACKAGE_FORMATS = {PackageFormat.fgdb}
# Formats whose input is a build table's parquet (`exports.tables`)
TABLE_PACKAGE_FORMATS = {
    PackageFormat.parquet,
    PackageFormat.shapefile,
    PackageFormat.fgdb,
    PackageFormat.csv,
    PackageFormat.dat,
}


class PackageLayer(BaseModel, extra="forbid"):
    """One layer of a file geodatabase: a build table's parquet, optionally renamed."""

    input: str
    name: str | None = None  # default: the input's name
    # OpenFileGDB layer creation options, over the entry's layer_options per key
    layer_options: dict[str, str] = {}
    # The product-metadata dataset and file the layer's documentation comes from, when
    # not the package dataset's own: e.g. an FGDB of many datasets' layers, each stamped
    # from its own dataset. file_id defaults to the entry's.
    metadata_dataset: str | None = None
    file_id: str | None = None
    # GDAL layer type, e.g. "MultiPolygon"; default: from the parquet (needed for an
    # empty layer, whose parquet names no geometry type)
    geometry_type: str | None = None

    @model_validator(mode="before")
    @classmethod
    def _from_name(cls, data: Any) -> Any:
        return {"input": data} if isinstance(data, str) else data

    @property
    def layer_name(self) -> str:
        return self.name or self.input


class PackageFile(BaseModel, extra="forbid"):
    """One output file of the recipe's `package` section, written to the package folder
    of each dataset(-variant) it names: package/{dataset}/dataset_files/ (or
    attachments/, see `attachment`)."""

    # The dataset(-variant), or several: the file goes in each one's folder
    dataset: str | list[str]
    # Build parquet name(s) (`exports.tables` names); for `copy`, a path in the build's
    # output folder (e.g. dataset_files/templatedb.zip), or many files: a folder, written
    # with a trailing slash (`dataset_files/demographics/`), or a glob
    # (`unit_change_summary/*.csv`, `**` for any depth)
    input: str | None = None
    inputs: list[str] | None = None
    format: PackageFormat | None = None
    # Escape hatch instead of a format: a Python file in the product directory, with an
    # optional function (default `package`): `package.py` or `package.py:my_function`.
    # See dcpy.lifecycle.builds.packaging.run_module for its signature.
    module: str | None = None
    # Default: from the input and format. May use the build's `{{ version }}`, rendered
    # when the recipe is planned.
    filename: str | None = None
    # copy of a folder or glob: the subfolder of dataset_files/ (or attachments/) the files
    # go under; default none. Each file keeps its path below the folder (for a glob, below
    # its last folder without wildcards).
    folder: str | None = None
    # The product-metadata file it's stamped from; default: the dataset's file of the
    # same filename
    file_id: str | None = None
    # Put it in attachments/ (a matched product-metadata file with is_metadata does too)
    attachment: bool = False
    # Zip a parquet, csv, dat or copied file into <filename>.zip (shapefiles and file
    # geodatabases are always zipped)
    zip: bool = False
    # Write the file into this zip in the dataset's folder instead, with every other
    # entry of the dataset that names it (e.g. flat_files.zip of many text files)
    archive: str | None = None
    # shapefile: the folder inside its zip holding the parts (default: none, the root)
    zip_folder: str | None = None
    # shapefile field names from the columns: "esri", cut to 10 characters as ArcGIS
    # does; "fgdb", as ArcGIS exports an FGDB layer (also SHAPE_Length / SHAPE_Area as
    # Shape_Leng / Shape_Area, last)
    field_names: Literal["esri", "fgdb"] = "esri"
    # CRS for a shapefile or FGDB whose input parquet declares none (e.g. "EPSG:2263")
    crs: str | None = None
    # shapefile text: "utf-8" (with a .cpg), or "ascii" (refuses anything else, no .cpg)
    encoding: Literal["ascii", "utf-8"] = "utf-8"
    # fgdb: its layers, in order (default: one per input, named by it)
    layers: list[PackageLayer] = []
    # fgdb: OpenFileGDB layer creation options for every layer
    layer_options: dict[str, str] = {}
    # csv: write a header row
    header: bool = True
    # csv: geometry as WKT, or as hex EWKB (with its SRID), as Postgres prints it
    geometry_text: Literal["wkt", "ewkb"] = "wkt"
    # csv and dat line endings; default: lf for csv, crlf for dat
    line_endings: Literal["lf", "crlf"] | None = None
    # dat: the column layout CSV (relative to the product directory), in the
    # text_formatting seed format (dcpy.utils.fixed_width.load_layout). Without one, the
    # input has one text column of already formatted lines, written as they are.
    layout: str | None = None
    # dat: end the file with a DOS end-of-file byte (0x1A)
    eof_marker: bool = False
    # Anything else a module entry wants
    custom: dict[str, Any] = {}

    @model_validator(mode="after")
    def _check(self) -> Self:
        if (self.format is None) == (self.module is None):
            raise ValueError(f"{self.label}: set one of `format` or `module`")
        given = [k for k in ("input", "inputs", "layers") if getattr(self, k)]
        if len(given) > 1:
            raise ValueError(f"{self.label}: set only one of {given}")
        if self.layers and self.format != PackageFormat.fgdb:
            raise ValueError(f"{self.label}: only fgdb takes `layers`")
        if self.format and self.format != PackageFormat.fgdb:
            if len(self.input_names) != 1:
                raise ValueError(f"{self.label}: {self.format} takes one input")
        if self.format == PackageFormat.fgdb and not self.input_names:
            raise ValueError(f"{self.label}: fgdb needs inputs or layers")
        if self.archive and self.zip:
            raise ValueError(f"{self.label}: set only one of `zip` and `archive`")
        if self.archive and not self.archive.endswith(".zip"):
            raise ValueError(f"{self.label}: an archive is a .zip ({self.archive})")
        if self.copies_many:
            given = [
                k for k in ("filename", "file_id", "zip", "archive") if getattr(self, k)
            ]
            if given:
                raise ValueError(
                    f"{self.label}: a folder or glob copy takes no {given}: its files "
                    "keep their names"
                )
        elif self.folder:
            raise ValueError(f"{self.label}: only a folder or glob copy takes `folder`")
        paths = self.input_names if self.format == PackageFormat.copy else []
        for path in [PurePosixPath(p) for p in [*paths, self.folder or ""]]:
            if path.is_absolute() or ".." in path.parts:
                raise ValueError(f"{self.label}: {path} must be relative, without ..")
        return self

    @property
    def copies_many(self) -> bool:
        """A copy of a folder (input ending in /) or a glob: many files, under their own
        names."""
        if self.format != PackageFormat.copy or not self.input:
            return False
        return self.input.endswith("/") or any(c in self.input for c in "*?[")

    @property
    def eol(self) -> str:
        """The line ending a csv or dat file is written with."""
        default = "crlf" if self.format == PackageFormat.dat else "lf"
        return "\r\n" if (self.line_endings or default) == "crlf" else "\n"

    @property
    def label(self) -> str:
        return (
            f"package entry {self.filename or self.input or self.inputs or self.module}"
        )

    @property
    def datasets(self) -> list[str]:
        return [self.dataset] if isinstance(self.dataset, str) else self.dataset

    @property
    def gdb_layers(self) -> list[PackageLayer]:
        return (
            self.layers
            or [PackageLayer(input=i) for i in self.inputs or []]
            or ([PackageLayer(input=self.input)] if self.input else [])
        )

    @property
    def input_names(self) -> list[str]:
        if self.layers:
            return [layer.input for layer in self.layers]
        return self.inputs or ([self.input] if self.input else [])

    @property
    def output_filename(self) -> str | None:
        """The file's name in the dataset's folder; None for a module entry without one,
        or a copy of many files."""
        if self.copies_many:
            return None
        if self.filename:
            name = self.filename
        elif not self.input_names or self.format is None:
            return None
        else:
            first = self.input_names[0]
            match self.format:
                case PackageFormat.copy:
                    name = Path(first).name
                case PackageFormat.shapefile:
                    name = f"{first}.shp.zip"
                case PackageFormat.fgdb:
                    name = f"{first}.gdb.zip"
                case _:
                    name = f"{first}.{self.format.value}"
        if self.zip and self.format not in (
            PackageFormat.shapefile,
            PackageFormat.fgdb,
        ):
            if not name.endswith(".zip"):
                name = f"{name}.zip"
        return name


# Package options `package.defaults` may set for every entry
PACKAGE_DEFAULT_KEYS = {
    "zip",
    "crs",
    "encoding",
    "layer_options",
    "eof_marker",
    "attachment",
    "archive",
    "line_endings",
    "field_names",
}


class PackageSection(BaseModel, extra="forbid"):
    """The recipe's `package` section: the files the build's package stage writes, per
    dataset(-variant), from the build's parquet (`exports.tables`) and output files."""

    # Options for every entry that doesn't set its own (keys: PACKAGE_DEFAULT_KEYS);
    # layer_options merge per key
    defaults: dict[str, Any] = {}
    # The product-metadata product entries are matched in; default: the recipe's product
    metadata_product: str | None = None
    files: list[PackageFile] = []

    @model_validator(mode="before")
    @classmethod
    def _apply_defaults(cls, data: Any) -> Any:
        if not isinstance(data, dict) or not data.get("defaults"):
            return data
        defaults = data["defaults"]
        unknown = sorted(set(defaults) - PACKAGE_DEFAULT_KEYS)
        if unknown:
            raise ValueError(
                f"package.defaults: unknown {unknown}; "
                f"takes {sorted(PACKAGE_DEFAULT_KEYS)}"
            )
        files = []
        for entry in data.get("files") or []:
            if isinstance(entry, dict):
                merged = {**defaults, **entry}
                if "layer_options" in defaults:
                    merged["layer_options"] = {
                        **defaults["layer_options"],
                        **(entry.get("layer_options") or {}),
                    }
                entry = merged
            files.append(entry)
        return {**data, "files": files}

    @model_validator(mode="after")
    def _check_collisions(self) -> Self:
        seen: dict[tuple[str, str], int] = {}
        archives = {(d, e.archive) for e in self.files if e.archive for d in e.datasets}
        for entry in self.files:
            name = entry.output_filename
            if name is None:
                continue
            if entry.archive:
                name = f"{entry.archive}/{name}"
            for dataset in entry.datasets:
                seen[(dataset, name)] = seen.get((dataset, name), 0) + 1
                if not entry.archive and (dataset, name) in archives:
                    seen[(dataset, name)] += 1
        duplicates = sorted(f"{d}/{n}" for (d, n), count in seen.items() if count > 1)
        if duplicates:
            raise ValueError(
                f"package writes {duplicates} more than once (set `filename`)"
            )
        return self


class PublishSettings(BaseModel, extra="forbid"):
    """How a product's builds are published."""

    # False: each build is published once it's packaged and QA'd, with no draft and no
    # approval (run.publish_build), e.g. a product made elsewhere, packaged as handed over
    review: bool = True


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
    # The build's package stage: output files per dataset(-variant), from its parquet
    package: PackageSection | None = None
    distribution: Distribution | None = None
    publish: PublishSettings = Field(default_factory=PublishSettings)
    stage_config: dict[str, StageConfig] = {}
    custom: dict[str, Any] | None = None
    duckdb_filename: str | None = None  # default: {product}_{version}.duckdb
    # Build config: flags a build can override (dcpy.lifecycle.builds.recipe_config).
    config: dict[str, ConfigDeclaration] = {}
    # Set by planning: each declared key's value for this build, defaults plus overrides.
    resolved_config: dict[str, ConfigValue] | None = None

    @model_validator(mode="before")
    @classmethod
    def _drop_archived_acl(cls, data: Any) -> Any:
        # Lock files and build_metadata.json archived before ACLs were dropped carry
        # `acl`. Nothing is public any more, so it's ignored. Planning rejects it in a
        # product's own recipe (see plan.plan_recipe). Builds collected before products
        # made elsewhere had recipes of their own carry `collect`.
        if isinstance(data, dict) and ("acl" in data or "collect" in data):
            data = {k: v for k, v in data.items() if k not in ("acl", "collect")}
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

    @model_validator(mode="after")
    def _check_package(self) -> Self:
        """A `package` section packages from `exports.tables`."""
        if not self.package:
            return self
        tables = {t.name for t in self.exports.tables} if self.exports else set()
        missing = sorted(
            {
                name
                for entry in self.package.files
                if entry.format in TABLE_PACKAGE_FORMATS
                for name in entry.input_names
                if name not in tables
            }
        )
        if missing:
            raise ValueError(f"package inputs {missing} aren't in exports.tables")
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
    # Set on a build made from another build's transform output (run.from_build): that build's
    # id. Its load_result and dbt_nodes are that build's: they made the output.
    from_build: str | None = None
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

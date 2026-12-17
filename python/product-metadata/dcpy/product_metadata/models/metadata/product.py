from __future__ import annotations

import string
import unicodedata
from typing import Any, ClassVar, List

from pydantic import BaseModel, Field, ValidationError, field_validator
from tabulate import tabulate  # type: ignore

from dcpy.utils.collections import deep_merge_dict as merge
from dcpy.utils.models import SortedSerializedBase, TemplatedYamlReader, YamlWriter
from dcpy.utils.schema import Column

ERROR_MISSING_COLUMN = "MISSING COLUMN"


# MISC UTILS
def normalize_text(s):
    """
    Normalize the text we may receive from the various metadata sources.
    Primarily useful for cleaning long-text like descriptions.
    """
    char_map = {
        "–": "-",  # en dash to hyphen
        "—": "-",  # em dash to hyphen
        "’": "'",  # curly apostrophe
        "“": '"',  # lcurly quote
        "”": '"',  # rcurly quote
    }
    translator = str.maketrans(char_map)
    # Normalize Unicode characters
    normalized = unicodedata.normalize("NFKD", s)
    # Apply the translation
    cleaned = normalized.translate(translator)
    return cleaned.strip()


class CustomizableBase(SortedSerializedBase, extra="forbid"):
    """A Base Pydantic class to allow extensibility of our models via a `custom`
    dictionary.

    Any additional attributes that aren't defined on our models should
    be added to `custom`. This is intended for domain-specific, non-generalized uses
    like data-dictionary generation (e.g. the `readme_data_type` field on the columns)

    It's also important that custom be preserved in the
    course of overriding, specifically with a deep merge of the dictionary elements.
    """

    custom: dict[str, Any] = {}


# COLUMNS
class ColumnValue(CustomizableBase):
    _head_sort_order = ["value", "description"]

    value: str
    description: str | None = None


def make_value_table(values: list[ColumnValue]) -> str:
    return (
        tabulate(
            [
                [str(v.value) + " ", str(v.description or " ") + " "]  # bool issue
                for v in values
            ],
            headers=["Value", "Description"],
            tablefmt="presto",
            maxcolwidths=[10, 40],
        )
        if values
        else ""
    )


class DatasetColumn(CustomizableBase, Column):
    _head_sort_order = ["id", "name", "data_type", "description"]
    _tail_sort_order = ["example", "values", "custom"]
    _repr_functions = {"values": make_value_table}

    # Note: id isn't intended to be overrideable, but is always required as a
    # pointer back to the original column.
    name: str | None = None
    # Widened from base Column's COLUMN_TYPES Literal to str so the field can hold
    # DCP semantic types and remain nullable in overrides. Format-specific Esri types
    # (e.g. "String", "SmallInteger") belong in custom["fgdb_data_type"] or
    # custom["shp_data_type"], not here.
    data_type: str | None = None  # type: ignore[assignment]
    data_source: str | None = None
    description: str | None = None
    limitations: str | None = None
    notes: str | None = None
    example: str | None = None
    deprecated: bool | None = None
    values: list[ColumnValue] | None = None

    def override(self, overrides: DatasetColumn) -> DatasetColumn:
        return DatasetColumn(**merge(self.model_dump(), overrides.model_dump()))


# FILE
class FileOverrides(CustomizableBase):
    filename: str | None = None
    type: str | None = None


class GdbLayerOverrides(CustomizableBase):
    """Per-layer overrides for a geodatabase file, applied on top of the file's
    overrides. `layer` must match an actual layer name in the GDB.

    Two equivalent shapes are accepted: flat `overridden_columns`/`attributes`
    (as CSCL's YAMLs use), and a nested `dataset_overrides` block, which can
    also omit columns (as PLUTO's YAML uses). Flat overrides apply first."""

    layer: str
    overridden_columns: list["DatasetColumn"] = []
    attributes: "DatasetAttributesOverride" = Field(
        default_factory=lambda: DatasetAttributesOverride()
    )
    # default_factory: DatasetOverrides is defined further down this module
    dataset_overrides: DatasetOverrides = Field(
        default_factory=lambda: DatasetOverrides()
    )


class File(CustomizableBase):
    """Describes an actual dataset file, e.g. dataset files or attachments."""

    id: str
    filename: str
    type: str | None = None
    is_metadata: bool | None = (
        None  # e.g. readmes, data_dictionaries, version_files, etc.
    )
    layers: list[GdbLayerOverrides] | None = None

    def override(self, overrides: FileOverrides) -> File:
        return File(
            **(self.model_dump() | overrides.model_dump()),
        )


# PACKAGE / ASSEMBLY
class PackageFile(CustomizableBase):
    """File found in a Package, e.g. a Zip. `filename` here refers to it's name
    in the package
    """

    id: str
    filename: str | None = None


class Package(CustomizableBase):
    """Container for lists of files. Used as assembly instructions."""

    id: str
    type: str = "zip"
    filename: str
    contents: List[PackageFile]


class DatasetOrgProductAttributesOverride(CustomizableBase):
    """Fields that might be set as a default at the Product/Org level."""

    agency: str | None = None
    agency_website_data_updated_automatically: bool | None = None
    attribution: str | None = None
    attribution_link: str | None = None
    can_be_automated: bool | None = None
    category: str | None = None
    contact_email: str | None = None
    contains_address: bool | None = (
        None  # `contains_address` refers specifically to addresses containing house, numbers + street names. (ie. not just streets, polys, etc.)
    )
    current_version: str | None = None
    data_collection_method: str | None = None
    data_change_frequency: str | None = None
    date_made_public: str | None = None
    disclaimer: str | None = None
    geocoded: bool | None = None
    on_agency_website: bool | None = None
    potential_uses: str | None = None
    projection: str | None = None
    publishing_frequency: str | None = None  # TODO: picklist values
    publishing_frequency_details: str | None = None
    publishing_purpose: str | None = None
    rows_removed: bool | None = None
    tags: List[str] | None = None


class DatasetAttributesOverride(DatasetOrgProductAttributesOverride):
    description: str | None = None
    display_name: str | None = None
    each_row_is_a: str | None = None
    summary: str | None = None


class DatasetAttributes(DatasetOrgProductAttributesOverride):
    display_name: str
    description: str = ""
    each_row_is_a: str
    summary: str | None = None

    def override(self, overrides: DatasetAttributesOverride) -> DatasetAttributes:
        return DatasetAttributes(**merge(self.model_dump(), overrides.model_dump()))

    def apply_defaults(self, defaults: BaseModel) -> DatasetAttributes:
        return DatasetAttributes(**merge(defaults.model_dump(), self.model_dump()))


class DatasetOverrides(CustomizableBase):
    overridden_columns: list[DatasetColumn] = []
    omitted_columns: list[str] = []
    attributes: DatasetAttributesOverride = DatasetAttributesOverride()


class Revision(CustomizableBase):
    date: str
    summary: str
    notes: str


class Dataset(CustomizableBase, YamlWriter):
    columns: list[DatasetColumn]
    attributes: DatasetAttributes
    revisions: list[Revision] = []

    def override(self, overrides: DatasetOverrides) -> Dataset:
        """Apply column updates and prune any columns specified as omitted"""
        overriden_cols_by_id = {c.id: c for c in overrides.overridden_columns}

        columns = [
            c.override(overriden_cols_by_id.get(c.id, DatasetColumn(id=c.id)))
            for c in self.columns
            if c.id not in overrides.omitted_columns
        ]

        return Dataset(
            columns=columns,
            attributes=self.attributes.override(overrides.attributes),
            revisions=self.revisions,
        )


# DESTINATION
class Destination(CustomizableBase):
    id: str
    type: str
    tags: list[str] = []
    current_version: str = ""
    # Whether a newly packaged version is distributed here automatically. Unset, it falls back
    # to the org's `destination_type_defaults` for this type, then to True.
    auto: bool | None = None

    @property
    def is_auto(self) -> bool:
        return self.auto is not False


class DestinationTypeDefaults(SortedSerializedBase, extra="forbid"):
    """Org-level defaults for every destination of one type."""

    auto: bool | None = None


class DestinationWithFiles(Destination):
    files: List[DestinationFile] = []


STORAGE_DESTINATION_TYPE = "storage"


class StorageDestination(BaseModel, extra="forbid"):
    """The `custom` block of a `type: storage` destination: write the package's files through
    the registered storage connector named `connector`, under `path`.

    `path` may use {product}, {dataset}, {version} and {destination_id}."""

    PATH_FIELDS: ClassVar[set[str]] = {
        "product",
        "dataset",
        "version",
        "destination_id",
    }

    connector: str
    path: str = "{product}/{version}/{dataset}"

    @field_validator("path")
    @classmethod
    def _known_fields(cls, path: str) -> str:
        try:
            fields = {
                f for _, f, _, _ in string.Formatter().parse(path) if f is not None
            }
        except ValueError as e:
            raise ValueError(f"can't parse path {path!r}: {e}") from e
        unknown = fields - cls.PATH_FIELDS
        if unknown:
            raise ValueError(
                f"path {path!r} uses {sorted(unknown)}; allowed: {sorted(cls.PATH_FIELDS)}"
            )
        if not path.strip("/"):
            raise ValueError("path can't be empty")
        return path

    @classmethod
    def from_destination(cls, destination: Destination) -> StorageDestination:
        if destination.type != STORAGE_DESTINATION_TYPE:
            raise ValueError(
                f"destination {destination.id} is type {destination.type!r}, not {STORAGE_DESTINATION_TYPE!r}"
            )
        return cls.model_validate(destination.custom)

    def render_path(self, **fields: str) -> str:
        """The target folder, without a trailing slash."""
        return self.path.format(**fields).rstrip("/")


class FileAndOverrides(SortedSerializedBase):
    _head_sort_order = ["file"]

    dataset_overrides: DatasetOverrides = DatasetOverrides()
    file: File


class DestinationFile(CustomizableBase):
    """Pointer to an actual `File`, with specifiable overrides."""

    id: str
    dataset_overrides: DatasetOverrides = DatasetOverrides()
    file_overrides: FileOverrides = FileOverrides()


class DestinationMetadata(SortedSerializedBase, YamlWriter):
    dataset: Dataset
    destination: Destination
    file: File


class DestinationPackageMetadata(SortedSerializedBase, YamlWriter):
    """Metadata for a dataset file and all associated files for distribution."""

    dataset: Dataset
    destination: Destination
    files: List[File | Package]


class Metadata(CustomizableBase, YamlWriter, TemplatedYamlReader):
    id: str
    attributes: DatasetAttributes
    assembly: List[Package] = []
    columns: List[DatasetColumn] = []
    files: List[FileAndOverrides] = []
    destinations: List[DestinationWithFiles] = []
    revisions: list[Revision] = []

    _head_sort_order = [
        "id",
        "attributes",
    ]
    _tail_sort_order = ["columns"]
    _exclude_falsey_values = False  # We never want to prune top-level attrs

    @property
    def dataset(self):
        return Dataset(
            attributes=self.attributes, columns=self.columns, revisions=self.revisions
        )

    def get_package(self, id: str) -> Package:
        packages = [p for p in self.assembly if p.id == id]
        if len(packages) != 1:
            raise Exception(f"There should exist one package with id: {id}")
        return packages[0]

    def query_destinations(self, *, ids=None, types=None, tags=None, auto=None):
        return [
            d.id
            for d in self.destinations
            if (not ids or d.id in ids)
            and (not types or d.type in types)
            # if there's any overlap in the tags
            and (not tags or set(d.tags) & tags)
            and (auto is None or d.is_auto == auto)
        ]

    def apply_destination_type_defaults(
        self, defaults: dict[str, DestinationTypeDefaults]
    ) -> None:
        """Fill each destination's unset `auto` from its type's defaults, else True."""
        for d in self.destinations:
            if d.auto is None:
                type_auto = defaults[d.type].auto if d.type in defaults else None
                d.auto = True if type_auto is None else type_auto

    def get_destination(self, id: str) -> DestinationWithFiles:
        dests = [d for d in self.destinations if d.id == id]
        if len(dests) != 1:
            raise Exception(f"There should exist one destination with id: {id}")
        return dests[0]

    def get_column(self, column_id: str):
        cols = [c for c in self.columns if c.id == column_id]
        if len(cols) != 1:
            raise Exception(
                f"There should exist one column with id: {column_id}. Found {len(cols)}"
            )
        return cols[0]

    def get_file_ids(self):
        return {f.file.id for f in self.files}

    def get_file_and_overrides(self, file_id: str) -> FileAndOverrides:
        files = [f for f in self.files if f.file.id == file_id]
        if len(files) != 1:
            raise Exception(f"There should exist one file with id: {file_id}")
        return files[0]

    def calculate_metadata(
        self, *, file_id: str, destination_id: str | None = None
    ) -> Dataset:
        if destination_id:
            return self.calculate_destination_metadata(
                file_id=file_id, destination_id=destination_id
            ).dataset
        else:
            return self.calculate_file_dataset_metadata(file_id=file_id)

    def calculate_file_dataset_metadata(self, *, file_id: str) -> Dataset:
        return self.dataset.override(
            self.get_file_and_overrides(file_id).dataset_overrides
        )

    def calculate_layer_dataset_metadata(self, *, file_id: str, layer: str) -> Dataset:
        file_dataset = self.calculate_file_dataset_metadata(file_id=file_id)
        file = self.get_file_and_overrides(file_id).file
        if not file.layers:
            return file_dataset
        matching = [lo for lo in file.layers if lo.layer == layer]
        if not matching:
            return file_dataset
        layer_overrides = matching[0]
        overrides = DatasetOverrides(
            overridden_columns=layer_overrides.overridden_columns,
            attributes=layer_overrides.attributes,
        )
        return file_dataset.override(overrides).override(
            layer_overrides.dataset_overrides
        )

    def calculate_destination_metadata(
        self, *, file_id: str, destination_id: str
    ) -> DestinationMetadata:
        dataset_file = self.get_file_and_overrides(file_id)

        destination = self.get_destination(destination_id)
        dest_files = [f for f in destination.files if f.id == file_id]
        if len(dest_files) != 1:
            raise Exception(
                f"Can't calculate overrides, because destination: {destination_id} doesn't reference file: {file_id}"
            )
        dest_file = dest_files[0]

        dataset_metadata = self.calculate_file_dataset_metadata(
            file_id=file_id
        ).override(dest_file.dataset_overrides)

        destination_file = (
            dataset_file.file
            if not dest_file
            else dataset_file.file.override(dest_file.file_overrides)
        )

        return DestinationMetadata(
            file=destination_file,
            dataset=dataset_metadata,
            destination=destination,
        )

    def validate_consistency(self):
        # validate file references
        errors = []

        column_ids = {c.id for c in self.columns}
        dataset_files_and_zip_ids = {f.id for f in self.assembly} | {
            f.file.id for f in self.files
        }

        # files
        for fo in self.files:
            for c in fo.dataset_overrides.overridden_columns:
                if c.id not in column_ids:
                    errors.append(
                        f"{ERROR_MISSING_COLUMN}: file {fo.file.id} references undefined column {c.id}"
                    )
            for c in fo.dataset_overrides.omitted_columns:
                if c not in column_ids:
                    errors.append(
                        f"{ERROR_MISSING_COLUMN}: file override for {fo.file.id} references undefined column {c}"
                    )
            layer_names = [lo.layer for lo in fo.file.layers or []]
            for name in sorted({n for n in layer_names if layer_names.count(n) > 1}):
                errors.append(
                    f"DUPLICATE LAYER: file {fo.file.id} declares layer {name} more than once"
                )
            for lo in fo.file.layers or []:
                for c in lo.dataset_overrides.overridden_columns:
                    if c.id not in column_ids:
                        errors.append(
                            f"{ERROR_MISSING_COLUMN}: layer {lo.layer} of file {fo.file.id} references undefined column {c.id}"
                        )
                for c in lo.dataset_overrides.omitted_columns:
                    if c not in column_ids:
                        errors.append(
                            f"{ERROR_MISSING_COLUMN}: layer {lo.layer} of file {fo.file.id} references undefined omitted column {c}"
                        )

        # destinations
        for d in self.destinations:
            for df in d.files:
                if df.id not in dataset_files_and_zip_ids:
                    errors.append(
                        f"MISSING FILE: destination {d.id} references undefined file {df.id}"
                    )
                for c in df.dataset_overrides.omitted_columns:
                    if c not in column_ids:
                        errors.append(
                            f"{ERROR_MISSING_COLUMN}: file override for dest {d.id} references undefined omitted column {c}"
                        )
                for c in df.dataset_overrides.overridden_columns:
                    if c.id not in column_ids:
                        errors.append(
                            f"{ERROR_MISSING_COLUMN}: destination {d.id} references undefined column {c.id}"
                        )

            if d.type == STORAGE_DESTINATION_TYPE:
                try:
                    StorageDestination.from_destination(d)
                except ValidationError as e:
                    problems = "; ".join(
                        f"{'.'.join(map(str, err['loc'])) or 'custom'}: {err['msg']}"
                        for err in e.errors()
                    )
                    errors.append(
                        f"INVALID STORAGE DESTINATION: destination {d.id}: {problems}"
                    )

        # assemblies
        for a in self.assembly:
            for df in a.contents:
                if df.id not in dataset_files_and_zip_ids:
                    errors.append(
                        f"MISSING FILE: zip {df.id} references undefined file {df.id}"
                    )

        for c in self.columns:
            if c.name is None:
                errors.append(f"MISSING COLUMN NAME: column id {c.id}")
            if c.data_type is None:
                errors.append(f"MISSING COLUMN DATA TYPE: column id {c.id}")

        return errors

    def apply_column_defaults(
        self, column_defaults: dict[tuple[str, str], DatasetColumn]
    ) -> list[DatasetColumn]:
        return [
            c.override(column_defaults[c.id, c.data_type])
            if c.data_type and (c.id, c.data_type) in column_defaults
            else c
            for c in self.columns
        ]

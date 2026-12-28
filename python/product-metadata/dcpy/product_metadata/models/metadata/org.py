from __future__ import annotations

from pathlib import Path
from typing import ClassVar, Literal

import pandas as pd
import yaml
from pydantic import BaseModel, Field, TypeAdapter, model_validator

from dcpy.product_metadata.models.metadata.artifacts import Artifact, Artifacts
from dcpy.product_metadata.models.metadata.data_dictionary import DataDictionary
from dcpy.product_metadata.models.metadata.product import (
    DatasetColumn,
    DatasetOrgProductAttributesOverride,
    DestinationTypeDefaults,
)
from dcpy.product_metadata.models.metadata.product import (
    Metadata as DatasetMetadata,
)
from dcpy.utils.collections import deep_merge_dict as merge
from dcpy.utils.models import SortedSerializedBase, TemplatedYamlReader, YamlWriter

ERROR_PRODUCT_DATASET_METADATA_INSTANTIATION = (
    "Error instantiating dataset metadata for"
)
ERROR_PRODUCT_METADATA_INSTANTIATION = "Error instantiating product metadata"

# What `{{ version }}` renders as when metadata is loaded without one (validation, listings,
# launch forms): metadata is rendered with the version being packaged or distributed.
UNVERSIONED = "VERSION"


class EsriSystemField(SortedSerializedBase, extra="forbid"):
    """An Esri-managed field (e.g. OBJECTID, Shape) documented in Esri metadata."""

    name: str
    data_type: str | None = None
    description: str | None = None
    data_source: str | None = None
    description_of_values: str | None = None
    position: Literal["leading", "trailing"] = "leading"
    replaces_columns: list[str] = []


class EsriSystemFields(SortedSerializedBase, extra="forbid"):
    """System fields to document, per Esri output type."""

    feature_class: list[EsriSystemField] = []
    table: list[EsriSystemField] = []
    shapefile: list[EsriSystemField] = []


class ProductAttributes(SortedSerializedBase, extra="forbid"):
    display_name: str | None = None
    description: str | None = None


MONTHS_PER_YEAR = 12
MAX_AHEAD = 24


class Cadence(SortedSerializedBase, extra="forbid"):
    """How often a product releases: `per_year` releases a year (majors, for a major_minor
    scheme), each followed by `minors` minor releases, evenly spaced over the year.

    PLUTO: `{per_year: 4, minors: 2}`: 26v1, 26v1.1, 26v1.2, 26v2, ... one a month. `monthly`
    and `quarterly` are shorthand for `{per_year: 12}` and `{per_year: 4}`. The releases have
    to tile the year in whole months.

    `ahead`: how many versions past today's the product's grid runs (default 1)."""

    SHORTHANDS: ClassVar[dict[str, dict[str, int]]] = {
        "monthly": {"per_year": 12},
        "quarterly": {"per_year": 4},
    }

    per_year: int = Field(ge=1)
    minors: int = Field(default=0, ge=0)
    ahead: int = Field(default=1, ge=0, le=MAX_AHEAD)

    @model_validator(mode="before")
    @classmethod
    def _shorthand(cls, value):
        if isinstance(value, str):
            if value not in cls.SHORTHANDS:
                raise ValueError(
                    f"cadence {value!r} isn't one of {', '.join(cls.SHORTHANDS)}, "
                    "or {per_year: N, minors: M}"
                )
            return cls.SHORTHANDS[value]
        return value

    @model_validator(mode="after")
    def _tiles_the_year(self):
        if MONTHS_PER_YEAR % self.releases_per_year:
            raise ValueError(
                f"cadence {self.label}: {self.releases_per_year} releases a year don't "
                "split the year into whole months"
            )
        return self

    @property
    def releases_per_year(self) -> int:
        return self.per_year * (self.minors + 1)

    @property
    def months_per_release(self) -> int:
        return MONTHS_PER_YEAR // self.releases_per_year

    @property
    def label(self) -> str:
        ahead = f", {self.ahead} ahead" if self.ahead != 1 else ""
        for name, shorthand in self.SHORTHANDS.items():
            if {"per_year": self.per_year, "minors": self.minors} == {
                "minors": 0,
                **shorthand,
            }:
                return name + ahead
        return (
            f"{self.per_year} a year"
            + (f", {self.minors} minors each" if self.minors else "")
            + ahead
        )


class ProductMetadataFile(
    SortedSerializedBase, YamlWriter, TemplatedYamlReader, extra="forbid"
):
    id: str
    # The scheme the product's versions are in (a registered version scheme's name, e.g.
    # major_minor), and how often it releases. Both optional; see dcpy.lifecycle.product_versions.
    version_scheme: str | None = None
    cadence: Cadence | None = None
    attributes: ProductAttributes = Field(default_factory=ProductAttributes)
    dataset_defaults: DatasetOrgProductAttributesOverride = Field(
        default_factory=DatasetOrgProductAttributesOverride
    )
    datasets: list[str] = []


class ProductMetadata(SortedSerializedBase, extra="forbid"):
    DATASET_NOT_LISTED_ERROR: ClassVar[str] = "Dataset not listed in metadata"

    root_path: Path
    metadata: ProductMetadataFile
    template_vars: dict = {}
    column_defaults: dict[tuple[str, str], DatasetColumn] = {}
    org_attributes: DatasetOrgProductAttributesOverride
    destination_type_defaults: dict[str, DestinationTypeDefaults] = {}

    @classmethod
    def from_path(
        cls,
        root_path: Path,
        template_vars: dict = {},
        column_defaults: dict[tuple[str, str], DatasetColumn] = {},
        org_attributes: DatasetOrgProductAttributesOverride = DatasetOrgProductAttributesOverride(),
        destination_type_defaults: dict[str, DestinationTypeDefaults] = {},
    ) -> ProductMetadata:
        return ProductMetadata(
            root_path=root_path,
            metadata=ProductMetadataFile.from_path(
                root_path / "metadata.yml", template_vars=template_vars
            ),
            template_vars=template_vars,
            column_defaults=column_defaults,
            org_attributes=org_attributes,
            destination_type_defaults=destination_type_defaults,
        )

    def _dataset_folders(self):
        return [p.parent.name for p in self.root_path.glob("*/*.yml")]

    def dataset(self, dataset_id: str) -> DatasetMetadata:
        if dataset_id not in self.metadata.datasets:
            raise Exception(f"{self.DATASET_NOT_LISTED_ERROR}: {dataset_id}")

        ds_md = DatasetMetadata.from_path(
            self.root_path / dataset_id / "metadata.yml",
            template_vars=self.template_vars,
        )
        if ds_md.id != dataset_id:
            raise Exception(
                (
                    "There is a mismatch between the dataset id listed at the"
                    f" dataset level ({ds_md.id}) vs the product-level ({dataset_id})"
                )
            )

        ds_md.attributes = ds_md.attributes.apply_defaults(
            self.metadata.dataset_defaults
        ).apply_defaults(self.org_attributes)

        ds_md.columns = ds_md.apply_column_defaults(self.column_defaults)
        ds_md.apply_destination_type_defaults(self.destination_type_defaults)

        return ds_md

    def get_datasets_by_id(self) -> dict[str, DatasetMetadata]:
        dataset_mds = [self.dataset(ds_id) for ds_id in self.metadata.datasets]
        return {m.id: m for m in dataset_mds}

    def all_destinations(self) -> list[dict]:
        """Get all destinations for a product"""
        found_dests = []
        for ds in self.get_datasets_by_id().values():
            for dest in ds.destinations:
                found_dests.append(
                    {
                        "product": self.metadata.id,
                        "dataset_id": ds.id,
                        "destination_id": dest.id,
                        "destination_type": dest.type,
                        "auto": dest.is_auto,
                        # "remote_id": (dest.custom or {}).get("four_four"),
                        "tags": set(dest.tags or []),
                        "custom": dest.custom,
                        "destination_path": f"{self.metadata.id}.{ds.id}.{dest.id}",
                    }
                )
        return found_dests

    def all_destinations_df(self, grouped: bool = False) -> pd.DataFrame:
        """Helper to display all destinations for a product.
        Using the `grouped` flag wil group the output to make things visually a little easier.
        """
        df = pd.DataFrame(self.all_destinations())
        return (
            df.set_index(["product", "dataset_id", "destination_id"]).sort_index()
            if grouped
            else df
        )

    def query_dataset_destinations(
        self,
        *,
        dataset_ids: set[str] | None = None,
        destination_filter: dict | None = None,
    ) -> list[str]:
        """Retrieve a list of destination paths for given filters.
        .e.g. [cscl.atomic_polygons.socrata, ...]
        """
        dataset_ids = (
            dataset_ids & set(self.metadata.datasets)
            if dataset_ids
            else set(self.metadata.datasets)
        )
        dest_paths = []
        for d in dataset_ids:
            dest_paths += [
                f"{self.metadata.id}.{d}.{dest_id}"
                for dest_id in self.dataset(d).query_destinations(
                    **(destination_filter or {})
                )
            ]
        return sorted(dest_paths)

    def validate_dataset_metadata(self) -> dict[str, list[str]]:
        product_errors = {}

        for ds_id in self.metadata.datasets:
            errors = []
            try:
                errors = self.dataset(ds_id).validate_consistency()
            except Exception as e:
                errors = [
                    f"Error instantiating dataset metadata for {self.metadata.id}: {ds_id}: {e}"
                ]
            if errors:
                product_errors[ds_id] = errors
        return product_errors


class ProductDatasetDestinationKey(BaseModel):
    product: str
    dataset: str
    destination: str


class OrgMetadataFile(TemplatedYamlReader, SortedSerializedBase, extra="forbid"):
    products: list[str]
    attributes: DatasetOrgProductAttributesOverride
    # Defaults per destination type, e.g. `bytes: {auto: false}`. A destination's own value wins.
    destination_type_defaults: dict[str, DestinationTypeDefaults] = {}


class OrgMetadata(SortedSerializedBase, extra="forbid"):
    PRODUCT_NOT_LISTED_ERROR: ClassVar[str] = "Product not listed in metadata"

    root_path: Path
    template_vars: dict = Field(default_factory=dict)
    metadata: OrgMetadataFile
    column_defaults: dict[tuple[str, str], DatasetColumn]
    esri_system_fields: EsriSystemFields = Field(default_factory=EsriSystemFields)
    data_dictionary: DataDictionary = DataDictionary()

    @classmethod
    def get_string_snippets(cls, path: Path) -> dict:
        s_path = path / "snippets" / "strings.yml"
        if not s_path.exists():
            return {}

        with open(s_path, "r", encoding="utf-8") as raw:
            yml = yaml.safe_load(raw) or {}
        if not isinstance(yml, dict):
            raise ValueError("snippets must be valid yml dict, not array")
        return yml

    @classmethod
    def get_column_defaults(cls, path: Path) -> dict[tuple[str, str], DatasetColumn]:
        c_path = path / "snippets" / "column_defaults.yml"
        if not c_path.exists():
            return {}
        with open(c_path, "r", encoding="utf-8") as raw:
            yml = yaml.safe_load(raw) or []
        columns = TypeAdapter(list[DatasetColumn]).validate_python(yml)
        return {(c.id, c.data_type): c for c in columns if c.data_type}

    @classmethod
    def get_esri_system_fields(cls, path: Path) -> EsriSystemFields:
        e_path = path / "snippets" / "esri_system_fields.yml"
        if not e_path.exists():
            return EsriSystemFields()
        with open(e_path, "r", encoding="utf-8") as raw:
            yml = yaml.safe_load(raw) or {}
        return EsriSystemFields.model_validate(yml)

    @classmethod
    def from_path(cls, path: Path, template_vars: dict | None = None):
        template_vars = merge(
            {"version": UNVERSIONED, **cls.get_string_snippets(path)},
            template_vars or {},
        )
        dd_default_path = path / "data_dictionary.yml"
        return OrgMetadata(
            root_path=path,
            metadata=OrgMetadataFile.from_path(
                path / "metadata.yml", template_vars=template_vars
            ),
            template_vars=template_vars,
            column_defaults=cls.get_column_defaults(path),
            esri_system_fields=cls.get_esri_system_fields(path),
            data_dictionary=DataDictionary.from_path(dd_default_path)
            if dd_default_path.exists()
            else DataDictionary(),
        )

    def product(self, name: str) -> ProductMetadata:
        if name not in self.metadata.products:
            raise Exception(f"{self.PRODUCT_NOT_LISTED_ERROR}: {name}")

        return ProductMetadata.from_path(
            root_path=self.root_path / "products" / name,
            template_vars=self.template_vars,
            column_defaults=self.column_defaults,
            org_attributes=self.metadata.attributes,
            destination_type_defaults=self.metadata.destination_type_defaults,
        )

    def validate_metadata(self) -> dict[str, dict[str, list[str]]]:
        product_errors = {}
        for p in self.metadata.products:
            try:
                errors = self.product(p).validate_dataset_metadata()
                if errors:
                    product_errors[p] = errors
            except Exception as e:
                product_errors[p] = {
                    "product-level-metadata": [
                        f"{ERROR_PRODUCT_METADATA_INSTANTIATION}: {e}"
                    ]
                }
        return product_errors

    def get_packaging_artifacts(self) -> list[Artifact]:
        return Artifacts.from_path(
            self.root_path / "packaging" / "artifacts.yml"
        ).artifacts

    def get_full_resource_path(self, file: str | Path):
        return self.root_path / "packaging" / "resources" / file

    def query_product_dataset_destinations(
        self,
        *,
        product_ids: set[str] | None = None,
        dataset_ids: set[str] | None = None,
        destination_filter: dict | None = None,
    ) -> list[str]:
        """Query for all destinations matching filters.
        Returns a list of destination paths in the format product.dataset.destination_id
        """
        all_dests = []
        for p_name in (
            (product_ids & set(self.metadata.products))
            if product_ids
            else set(self.metadata.products)
        ):
            all_dests += self.product(p_name).query_dataset_destinations(
                dataset_ids=dataset_ids, destination_filter=destination_filter or {}
            )
        return sorted(all_dests)

    def query_auto_destinations(
        self,
        *,
        product_ids: set[str] | None = None,
        dataset_ids: set[str] | None = None,
    ) -> list[str]:
        """Destination paths (product.dataset.destination_id) a newly packaged version is
        distributed to automatically: those without `auto: false`."""
        return self.query_product_dataset_destinations(
            product_ids=product_ids,
            dataset_ids=dataset_ids,
            destination_filter={"auto": True},
        )

    def get_product_dataset_destinations(self, destination_path: str):
        prod, ds, dest_id = destination_path.split(".")
        return self.product(prod).dataset(ds).get_destination(dest_id)

    def get_all_destination_current_versions(self) -> list[str]:
        """Get all destination paths with their current_version.
        Returns a sorted list of strings in format: product.dataset.destination|current_version
        """
        result = []
        for p_name in self.metadata.products:
            product = self.product(p_name)
            for ds in product.get_datasets_by_id().values():
                # Get the resolved current_version from dataset attributes (has org/product defaults applied)
                dataset_version = ds.attributes.current_version or ""

                for dest in ds.destinations:
                    # Destination can override the dataset version
                    version = (
                        dest.current_version
                        if dest.current_version
                        else dataset_version
                    )
                    result.append(f"{p_name}.{ds.id}.{dest.id}|{version}")

        return sorted(result)

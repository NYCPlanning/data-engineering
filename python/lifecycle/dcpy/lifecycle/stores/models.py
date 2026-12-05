"""Keys and models for lifecycle's stores: product builds/drafts/publish/plans in the
publishing bucket, and dataset archives in the recipes bucket."""

from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass
from datetime import datetime
from typing import Literal

from pydantic import BaseModel

from dcpy.connectors.ingest_datastore import DatasetType

ValidAclValues = Literal["public-read", "private"]


#### Publishing/Artifact Keys ####


class ProductKey(ABC):
    product: str

    @property
    @abstractmethod
    def path(self) -> str:
        raise NotImplementedError("ProductKey is an abstract class")


@dataclass
class PublishKey(ProductKey):
    product: str
    version: str

    def __str__(self):
        return f"{self.product} - {self.version}"

    @property
    def path(self) -> str:
        return f"{self.product}/publish/{self.version}"


@dataclass
class DraftKey(ProductKey):
    product: str
    version: str
    revision: str

    def __str__(self):
        return f"Draft: {self.product} - {self.version} ({self.revision})"

    @property
    def path(self) -> str:
        return f"{self.product}/draft/{self.version}/{self.revision}"


@dataclass
class BuildKey(ProductKey):
    product: str
    build: str

    def __str__(self):
        return f"Build: {self.product} - {self.build}"

    @property
    def path(self) -> str:
        return f"{self.product}/build/{self.build}"


@dataclass
class PlanKey(ProductKey):
    product: str
    version: str
    revision: str

    def __str__(self):
        return f"Plan: {self.product} - {self.version} ({self.revision})"

    @property
    def path(self) -> str:
        return f"{self.product}/plan/{self.version}/{self.revision}"


@dataclass
class PrivateKey(ProductKey):
    """Key for private datasets stored in edm-private bucket.

    Simple structure: {dataset}/{version}
    No folder_name hierarchy like publish/draft/build.
    """

    product: str
    version: str

    def __str__(self):
        return f"Private: {self.product} - {self.version}"

    @property
    def path(self) -> str:
        return f"{self.product}/{self.version}"


#### Recipe/Dataset Models ####


class RawDatasetKey(BaseModel, extra="forbid"):
    id: str
    timestamp: datetime
    filename: str


class DatasetKey(BaseModel, extra="forbid"):
    id: str
    version: str


def _type_to_extension(dst: DatasetType) -> str:
    mapping = {"pg_dump": "sql", "csv": "csv", "parquet": "parquet", "xlsx": "xlsx"}
    return mapping[dst]


class Dataset(BaseModel, extra="forbid"):
    id: str
    version: str
    file_type: DatasetType | None = None

    @property
    def file_name(self) -> str:
        if self.file_type is None:
            raise Exception("File type must be defined to get file name")
        return f"{self.id}.{_type_to_extension(self.file_type)}"

    @property
    def key(self) -> DatasetKey:
        return DatasetKey(id=self.id, version=self.version)

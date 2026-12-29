import json
import shutil
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from enum import StrEnum
from pathlib import Path
from tempfile import TemporaryDirectory

import yaml
from pydantic import AliasChoices, AliasPath, BaseModel, Field

from dcpy.connectors import checks
from dcpy.connectors.hybrid_pathed_storage import PathedStorageConnector
from dcpy.connectors.registry import VersionedConnector
from dcpy.utils import s3_metadata
from dcpy.utils.logging import logger

config_filename = "config.json"
# DigitalOcean's archive (read-only now) has a `latest/` copy of one version per dataset.
# Nothing writes or reads it any more: it's skipped wherever versions are listed.
LEGACY_POINTER_FOLDER = "latest"


class DatasetType(StrEnum):
    pg_dump = "pg_dump"
    csv = "csv"
    parquet = "parquet"
    xlsx = "xlsx"  # needed for a few "legacy" products. Aim to phase out
    json = "json"
    shapefile = "shapefile"
    geodatabase = "gdb"
    # a zip of parquet files, loaded as one table per file in a schema named import_as
    parquet_bundle = "parquet_bundle"
    other = "Other"

    def to_extension(self) -> str:
        mapping = {
            "pg_dump": "sql",
            "csv": "csv",
            "parquet": "parquet",
            "xlsx": "xlsx",
            "json": "json",
            "shapefile": "shp",
            "gdb": "gdb.zip",
            "parquet_bundle": "zip",
            "other": "dat",
        }
        return mapping[self.value]

    @classmethod
    def from_extension(cls, s: str) -> "DatasetType | None":
        match s:
            case "sql":
                return cls.pg_dump
            case "csv":
                return cls.csv
            case "parquet":
                return cls.parquet
            case "xlsx":
                return cls.xlsx
            case _:
                return None


# Reads the config.json of any edm-recipes archive, ingest or library-era.
class SparseConfig(BaseModel, extra="allow"):
    id: str = Field(
        validation_alias=AliasChoices(
            "id",  # ingest
            "name",  # ingest - outdated
            AliasPath("dataset", "name"),  # library
        )
    )
    version: str = Field(
        validation_alias=AliasChoices(
            "timestamp",  # ingest - raw
            "version",  # ingest
            AliasPath("dataset", "version"),  # library
        )
    )
    name: str | None = Field(
        None,
        validation_alias=AliasChoices(
            AliasPath("attributes", "name"),  # ingest
        ),
    )
    run_timestamp: datetime | None = Field(
        None,
        validation_alias=AliasChoices(
            AliasPath("transformation", "run_details", "timestamp"),  # ingest
            "timestamp",  # ingest - raw
            AliasPath("run_details", "timestamp"),  # ingest - outdated
            AliasPath("execution_details", "timestamp"),
        ),
    )


# Where a dataset config.json records when it was archived: ingest, older ingest, library.
_ARCHIVE_TIMESTAMP_PATHS = [
    ("transformation", "run_details", "timestamp"),
    ("run_details", "timestamp"),
    ("execution_details", "timestamp"),
]


# Concurrent archive-date lookups in get_archive_dates.
ARCHIVE_DATE_WORKERS = 16


def _comparable(dt: datetime | None) -> datetime:
    """Naive and aware datetimes don't compare: read a naive one as UTC."""
    assert dt is not None
    return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)


def archive_timestamp_from_config(config: dict) -> datetime | None:
    """When the archive was written, by the run's own clock, from its config.json.

    Unlike object dates, this survives a copy to another store. None when the config
    doesn't say, or says something unparseable.
    """
    for path in _ARCHIVE_TIMESTAMP_PATHS:
        value: object = config
        for part in path:
            value = value.get(part) if isinstance(value, dict) else None
        if isinstance(value, datetime):
            return value
        if isinstance(value, str):
            try:
                return datetime.fromisoformat(value)
            except ValueError:
                continue
    return None


class Connector(VersionedConnector, arbitrary_types_allowed=True):
    conn_type: str = "ingest_datastore"
    storage: PathedStorageConnector
    # Refuse every write: for an archive this process may only read from.
    read_only: bool = False

    def _check_writable(self) -> None:
        if self.read_only:
            raise PermissionError(f"{self.conn_type} is read-only")

    def check(
        self, timeout: float = checks.DEFAULT_TIMEOUT_SECONDS
    ) -> checks.CheckResult:
        return self.storage.check(timeout)

    def _push(
        self,
        key: str,
        *,
        version: str,
        filepath: Path,
        config: BaseModel,
        overwrite: bool = False,
        **kwargs,
    ) -> dict:
        self._check_writable()
        dest_folder_path = f"{key}/{version}"

        dest_key = f"{key}/{version}/{config_filename}"
        if self.storage.exists(dest_key) and not overwrite:
            raise Exception(
                f"Archived dataset '{dest_key}' already exists for connector {self.conn_type}, cannot overwrite"
            )

        if overwrite and self.storage.exists(dest_folder_path):
            self._set_aside_library_archive(key, version)

        with TemporaryDirectory() as tmp_dir:
            config_path = Path(tmp_dir) / config_filename
            with open(config_path, "w") as f:
                f.write(
                    json.dumps(
                        config.model_dump(exclude_none=True, mode="json"), indent=4
                    )
                )
            # Pushed as a folder so it replaces whatever was there. Writing the files
            # individually leaves everything else in place, and builds pick a file type from
            # this folder: a library-era .sql left beside a new parquet would win.
            version_dir = Path(tmp_dir) / version
            version_dir.mkdir()
            shutil.copy(filepath, version_dir / filepath.name)
            shutil.copy(config_path, version_dir / config_filename)
            self.storage.push(
                dest_folder_path, filepath=version_dir, overwrite=overwrite
            )
        return {}

    def _set_aside_library_archive(self, key: str, version: str) -> None:
        """Move a library-era archive at this version to `<version>_library/`.

        An ingest archive being overwritten is simply replaced. A library one is kept,
        since its files (including its parquet) have no other copy.
        """
        folder = f"{key}/{version}"
        if self.storage.exists(f"{folder}/{config_filename}") and not self._is_library(
            key, version
        ):
            return
        dest = f"{folder}_library"
        logger.info(f"Moving library archive {folder} to {dest}")
        with TemporaryDirectory() as tmp_dir:
            local = Path(tmp_dir) / "library"
            self.storage.pull(folder, local)
            # Only reached under an explicit overwrite (ingest --overwrite).
            self.storage.push(dest, filepath=local, merge=True, overwrite=True)

    def push_versioned(self, key: str, version: str, **kwargs) -> dict:
        return self._push(key, version=version, **kwargs)

    def pull_versioned(
        self, key: str, version: str, destination_path: Path, **kwargs
    ) -> dict:
        filename = kwargs.get(
            "filename",
            f"{key}.{DatasetType(kwargs.get('file_type', 'parquet')).to_extension()}",
        )
        # Versions are immutable, so a local copy from an earlier pull is reused. Pulls
        # land under a temp name first, so an interrupted download is never mistaken for one.
        local_path = destination_path / filename
        if local_path.exists():
            logger.info(f"Using cached {local_path}")
            return {"path": local_path}
        partial_path = local_path.with_name(f"{local_path.name}.partial")
        self.storage.pull(f"{key}/{version}/{filename}", partial_path)
        partial_path.replace(local_path)
        return {"path": local_path}

    def list_versions(self, key: str, *, sort_desc: bool = True, **kwargs) -> list[str]:
        """Version folders of `key`, sorted as strings. Library archives set aside as
        `<version>_library`, and DigitalOcean's `latest/` pointer folders, aren't versions.
        Library-era folders without a config.json are."""
        return sorted(
            (
                v
                for v in self.storage.get_subfolders(key)
                if v != LEGACY_POINTER_FOLDER and not v.endswith("_library")
            ),
            reverse=sort_desc,
        )

    def list_archived_versions(
        self, key: str | None = None
    ) -> dict[str, dict[str, datetime | None]]:
        """Archived versions of dataset `key`, or of every dataset when it's left out, from one
        recursive listing: {dataset id: {version: when its config.json was written}}.

        A version counts once its config.json is there; ingest writes it with the data.
        Library archives set aside as `<version>_library`, and DigitalOcean's `latest/` pointer
        folders, aren't versions.
        """
        archived: dict[str, dict[str, datetime | None]] = {}
        for path, modified in self.storage.list_files(key or ""):
            parts = path.split("/")
            if len(parts) != 3 or parts[2] != config_filename:
                continue
            dataset_id, version, _ = parts
            if version == LEGACY_POINTER_FOLDER or version.endswith("_library"):
                continue
            archived.setdefault(dataset_id, {})[version] = modified
        return archived

    def _get_config_obj(self, key: str, version: str) -> dict:
        with TemporaryDirectory() as tmp_dir:
            self.storage.pull(
                f"{key}/{version}/{config_filename}", destination_path=Path(tmp_dir)
            )
            with open(Path(tmp_dir) / config_filename, "r", encoding="utf-8") as raw:
                return yaml.safe_load(raw.read())

    def get_sparse_config(self, key: str, version: str) -> SparseConfig:
        return SparseConfig(**self._get_config_obj(key, version))

    def _is_library(self, key: str, version: str) -> bool:
        """
        DCP-specific check for backwards compatibility - checks if dataset was
        archived by our old tool, `library`

        Not intended for general use in dcpy
        """
        config_dict = self._get_config_obj(key, version)
        return "dataset" in config_dict

    def get_latest_version(self, key: str, **kwargs) -> str:
        """The most recently archived version of `key`, by get_archive_date.

        For QA and debugging: builds resolve `freshest` (highest by version order) instead,
        which lifecycle computes, since below lifecycle a version is an opaque string.
        """
        dates = self.get_archive_dates(key)
        if not dates:
            raise LookupError(f"No archived versions of '{key}' in {self}")
        undated = sorted(v for v, d in dates.items() if d is None)
        if undated:
            raise ValueError(
                f"Can't tell when {key} {undated} was archived, so can't say which "
                "version is latest"
            )
        return max(dates, key=lambda v: _comparable(dates[v]))

    def get_archive_dates(self, key: str) -> dict[str, datetime | None]:
        """{version: get_archive_date} for every archived version of `key`."""
        versions = self.list_versions(key)
        with ThreadPoolExecutor(max_workers=ARCHIVE_DATE_WORKERS) as pool:
            return dict(
                zip(
                    versions,
                    pool.map(lambda v: self.get_archive_date(key, v), versions),
                )
            )

    def version_exists(self, key: str, version: str, **kwargs) -> bool:
        return self.storage.exists(f"{key}/{version}")

    def get_name(self, key: str, version: str) -> str | None:
        return self.get_sparse_config(key, version).name

    def _version_files(self, key: str, version: str) -> dict[str, datetime | None]:
        """Files directly in one version's folder: {file name: last modified}."""
        folder = f"{key}/{version}/"
        return {
            path.removeprefix(folder): modified
            for path, modified in self.storage.list_files(folder)
            if path.startswith(folder) and "/" not in path.removeprefix(folder)
        }

    def _read_config(self, key: str, version: str) -> dict | None:
        try:
            return json.loads(
                self.storage.read_bytes(f"{key}/{version}/{config_filename}")
            )
        except json.JSONDecodeError:
            return None

    def get_file_names(self, key: str, version: str) -> list[str]:
        """Names of the files directly in the version's folder."""
        return sorted(self._version_files(key, version))

    def get_file_types(self, key: str, version: str) -> set[DatasetType]:
        """Dataset types of the version's files, by extension."""
        types = {
            DatasetType.from_extension(Path(name).suffix.strip("."))
            for name in self._version_files(key, version)
        }
        return {t for t in types if t is not None}

    def get_preferred_file_type(
        self, key: str, version: str, preferences: list[DatasetType]
    ) -> DatasetType:
        file_types = self.get_file_types(key, version)
        if not file_types:
            raise FileNotFoundError(f"No files found for dataset {key} {version}.")
        if not file_types.intersection(preferences):
            raise FileNotFoundError(
                f"No preferred file types found for dataset {key} {version}. Preferred file "
                f"types: {preferences}. Found filetypes: {file_types}."
            )
        return next(t for t in preferences if t in file_types)

    def get_archive_date(self, key: str, version: str) -> datetime | None:
        """When the version was archived.

        In order: the run timestamp in its config.json (see archive_timestamp_from_config), then
        the date-created custom metadata, then the last-modified time, of config.json (or the
        first file by name, without one). The config's timestamp is the only one a copy to
        another store keeps.
        """
        files = self._version_files(key, version)
        if not files:
            return None
        config = self._read_config(key, version) if config_filename in files else None
        if config and (timestamp := archive_timestamp_from_config(config)):
            return timestamp
        name = config_filename if config_filename in files else sorted(files)[0]
        metadata = self.storage.get_metadata(f"{key}/{version}/{name}")
        if date_created := metadata.get(s3_metadata.DATE_CREATED):
            return datetime.fromisoformat(date_created)
        return files[name]

    def get_url(self, key: str, version: str) -> str | None:
        """Source URL the version was ingested from, from its config.json."""
        if config_filename not in self._version_files(key, version):
            return None
        config = self._read_config(key, version)
        return (config or {}).get("attributes", {}).get("url")

    def __str__(self) -> str:
        return f"ingest datastore connector at {self.storage.storage}"

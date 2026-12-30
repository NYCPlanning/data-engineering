# Deferred annotation evaluation: read_shapefile()'s return type references geopandas,
# but the import itself is lazy (inside the function) so this module - and everything
# that imports it, including dcpy.lifecycle.builds's own __init__ - stays importable
# without geopandas/GDAL installed unless read_shapefile() is actually called. The
# TYPE_CHECKING import below is only for mypy/pyright; it's never evaluated at runtime.
from __future__ import annotations

import tempfile
from dataclasses import dataclass
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import TYPE_CHECKING
from zipfile import ZipFile

import pandas as pd
import yaml

from dcpy.lifecycle.builds.connector import get_drafts_default_connector
from dcpy.lifecycle.builds.models import BuildMetadata

if TYPE_CHECKING:
    import geopandas as gpd


def get_dataset_versions(product: str) -> list[str]:
    """Get draft versions using drafts connector.

    Note: keys for drafts have both the dataset version (e.g. "24v1")
    and the revision, e.g. 1-my-draft. This returns just the versions.
    """
    draft_versions = get_drafts_default_connector().list_versions(
        product, sort_desc=True
    )

    # Extract just the version part from version.revision format
    versions_set = set()
    for version_revision in draft_versions:
        if "." in version_revision:
            version = version_revision.split(".")[0]
            versions_set.add(version)

    return sorted(list(versions_set), reverse=True)


def get_dataset_version_revisions(product: str, version: str) -> list[str]:
    """Get draft revisions for a specific version using drafts connector.

    e.g. return all revisions (1-my-draft, 2-my-other-draft) for a version"""
    all_draft_versions = get_drafts_default_connector().list_versions(
        product, sort_desc=True
    )

    # Filter to only revisions for the specific version
    revisions = []
    for version_revision in all_draft_versions:
        if "." in version_revision:
            v, revision = version_revision.rsplit(".", maxsplit=1)
            if v == version:
                revisions.append(revision)

    return sorted(revisions, reverse=True)


def get_revision_label(product: str, version: str, revision_num: int) -> str:
    """Get draft revision label for a specific revision number using drafts connector."""
    revisions = get_dataset_version_revisions(product, version)
    for r in revisions:
        revision_split = r.split("-", maxsplit=1)
        if revision_split[0] == str(revision_num):
            return revision_split[1] if len(revision_split) > 1 else ""

    raise ValueError(f"Draft revision {revision_num} not found in {revisions}")


def normalize_source_data_versions(df: pd.DataFrame) -> pd.DataFrame:
    """Index a source_data_versions.csv by dataset, renaming the dataset column
    (schema_name or dataset) to datalibrary_name and v to version."""
    dataset_column = "schema_name" if "schema_name" in df.columns else "dataset"
    df = df.rename(columns={dataset_column: "datalibrary_name", "v": "version"})
    return df.sort_values(by="datalibrary_name").set_index("datalibrary_name")


def get_source_data_versions(product: str, version: str, revision: str) -> pd.DataFrame:
    """Get source data versions for a draft."""

    drafts_conn = get_drafts_default_connector()
    with TemporaryDirectory() as _dir:

        def pull(source_path: str) -> dict:
            return drafts_conn.pull_versioned(
                key=product,
                version=f"{version}.{revision}",
                source_path=source_path,
                destination_path=Path(_dir),
            )

        # Builds exported through lifecycle keep it in attachments/
        try:
            result = pull("source_data_versions.csv")
        except FileNotFoundError:
            result = pull("attachments/source_data_versions.csv")

        df = pd.read_csv(result["path"], dtype=str)
    return normalize_source_data_versions(df)


@dataclass
class _FullDraftKey:
    product: str
    dataset_version: str
    revision_num: int
    revision_label: str

    @property
    def revision(self) -> str:
        """Return formatted revision string (e.g., '1' or '1-label')."""
        if self.revision_label:
            return f"{self.revision_num}-{self.revision_label}"
        return str(self.revision_num)

    def __str__(self):
        return f"{self.product}::{self.dataset_version}::{self.revision}"


def resolve_full_version(
    product: str,
    dataset_version: str,
    *,
    # Pass either the revision_num or the full_revision (num+label)
    revision_num: int | None = None,
    full_revision: str = "",
) -> _FullDraftKey:
    """Resolve full draft version information from either revision_num or full_revision.

    Args:
        product: Product name
        dataset_version: Version string (e.g., "25v3")
        revision_num: Revision number (mutually exclusive with full_revision)
        full_revision: Full revision string like "1-fix-bug" (mutually exclusive with revision_num)

    Returns:
        _FullDraftKey: Object containing dataset_version, revision_num, and revision_label

    Raises:
        ValueError: If neither or both revision_num and full_revision are provided
    """
    if not (revision_num or full_revision) or (revision_num and full_revision):
        raise ValueError(
            "Exactly one of revision_num or full_revision must be provided"
        )

    if revision_num:
        return _FullDraftKey(
            product=product,
            dataset_version=dataset_version,
            revision_num=revision_num,
            revision_label=get_revision_label(product, dataset_version, revision_num),
        )
    else:
        # "2-fixes-bad-bbls": the number, then the summary (which may have dashes)
        revision_parts = full_revision.split("-", maxsplit=1)
        return _FullDraftKey(
            product=product,
            dataset_version=dataset_version,
            revision_num=int(revision_parts[0]),
            revision_label=revision_parts[1] if len(revision_parts) == 2 else "",
        )


def get_metadata(product: str, full_version: str) -> BuildMetadata:
    """Get metadata for a draft.

    Args:
        product: Product name
        full_version: Full version string like "25v3.1-my-draft"
    """
    with TemporaryDirectory() as _dir:
        md_path = (
            get_drafts_default_connector()
            .pull_versioned(
                key=product,
                version=full_version,
                source_path="build_metadata.json",
                destination_path=Path(_dir),
            )
            .get("path")
        )
        return BuildMetadata(**yaml.safe_load(open(md_path).read()))


# File Query Functions (for QA apps)


def list_all_drafts(product: str) -> list[str]:
    """List all drafts for a product (returns full version.revision strings).

    Args:
        product: Product name

    Returns:
        List of draft version.revision strings (e.g., "24v1.1-my-draft")
    """
    return get_drafts_default_connector().list_versions(product, sort_desc=True)


def read_csv(
    product: str, version: str, revision: str, filepath: str, **kwargs
) -> pd.DataFrame:
    """Read CSV file from a draft.

    Args:
        product: Product name
        version: Version string (e.g., "24v1")
        revision: Revision string (e.g., "1-my-draft")
        filepath: Path to CSV file within the draft
        **kwargs: Additional arguments passed to pd.read_csv()

    Returns:
        DataFrame containing the CSV data
    """
    connector = get_drafts_default_connector()
    full_version = f"{version}.{revision}"

    with tempfile.NamedTemporaryFile(suffix=".csv", delete=False) as tmp:
        tmp_path = Path(tmp.name)

    try:
        result = connector.pull_versioned(
            key=product,
            version=full_version,
            filepath=filepath,
            destination_path=tmp_path,
        )
        return pd.read_csv(result["path"], **kwargs)
    finally:
        if tmp_path.exists():
            tmp_path.unlink()


def read_parquet(
    product: str, version: str, revision: str, filepath: str, **kwargs
) -> pd.DataFrame:
    """Read Parquet file from a draft.

    Args:
        product: Product name
        version: Version string (e.g., "24v1")
        revision: Revision string (e.g., "1-my-draft")
        filepath: Path to Parquet file within the draft
        **kwargs: Additional arguments passed to pd.read_parquet()

    Returns:
        DataFrame containing the Parquet data
    """
    connector = get_drafts_default_connector()
    full_version = f"{version}.{revision}"

    with tempfile.NamedTemporaryFile(suffix=".parquet", delete=False) as tmp:
        tmp_path = Path(tmp.name)

    try:
        result = connector.pull_versioned(
            key=product,
            version=full_version,
            filepath=filepath,
            destination_path=tmp_path,
        )
        return pd.read_parquet(result["path"], **kwargs)
    finally:
        if tmp_path.exists():
            tmp_path.unlink()


def get_file(product: str, version: str, revision: str, filepath: str) -> bytes:
    """Get raw file contents from a draft.

    Args:
        product: Product name
        version: Version string (e.g., "24v1")
        revision: Revision string (e.g., "1-my-draft")
        filepath: Path to file within the draft

    Returns:
        Raw bytes of the file
    """
    connector = get_drafts_default_connector()
    full_version = f"{version}.{revision}"

    with TemporaryDirectory() as temp_dir:
        result = connector.pull_versioned(
            key=product,
            version=full_version,
            filepath=filepath,
            destination_path=Path(temp_dir),
        )
        with open(result["path"], "rb") as f:
            return f.read()


def get_filenames(product: str, version: str, revision: str) -> list[str]:
    """Get list of all filenames in a draft.

    Args:
        product: Product name
        version: Version string (e.g., "24v1")
        revision: Revision string (e.g., "1-my-draft")

    Returns:
        List of filenames in the draft
    """
    # This requires listing objects in the connector's storage
    raise NotImplementedError(
        "get_filenames() requires connector-level support for listing objects. "
        "Use the connector directly if you need this functionality."
    )


def read_shapefile(
    product: str, version: str, revision: str, filepath: str
) -> gpd.GeoDataFrame:
    """Read shapefile from a draft.

    Args:
        product: Product name
        version: Version string (e.g., "24v1")
        revision: Revision string (e.g., "1-my-draft")
        filepath: Path to shapefile (typically .shp.zip) within the draft

    Returns:
        GeoDataFrame containing the shapefile data
    """
    import geopandas as gpd

    connector = get_drafts_default_connector()
    full_version = f"{version}.{revision}"

    with tempfile.NamedTemporaryFile(suffix=".shp.zip", delete=False) as tmp:
        tmp_path = Path(tmp.name)

    try:
        result = connector.pull_versioned(
            key=product,
            version=full_version,
            filepath=filepath,
            destination_path=tmp_path,
        )
        return gpd.read_file(result["path"])
    finally:
        if tmp_path.exists():
            tmp_path.unlink()


def get_zip(product: str, version: str, revision: str, filepath: str) -> ZipFile:
    """Get ZipFile object from a draft.

    Args:
        product: Product name
        version: Version string (e.g., "24v1")
        revision: Revision string (e.g., "1-my-draft")
        filepath: Path to zip file within the draft

    Returns:
        ZipFile object
    """
    file_bytes = get_file(product, version, revision, filepath)
    from io import BytesIO

    return ZipFile(BytesIO(file_bytes))

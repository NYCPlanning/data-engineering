# Deferred annotation evaluation: read_shapefile()'s return type references geopandas,
# but the import itself is lazy (inside the function) so this module - and everything
# that imports it, including dcpy.lifecycle.builds's own __init__ - stays importable
# without geopandas/GDAL installed unless read_shapefile() is actually called. The
# TYPE_CHECKING import below is only for mypy/pyright; it's never evaluated at runtime.
from __future__ import annotations

import json
import tempfile
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import TYPE_CHECKING, Any
from zipfile import ZipFile

import pandas as pd
import yaml

if TYPE_CHECKING:
    import geopandas as gpd

from dcpy.configuration import BUILD_NAME
from dcpy.lifecycle import versions
from dcpy.lifecycle.builds.artifacts import drafts
from dcpy.lifecycle.builds.connector import (
    get_builds_default_connector,
    get_drafts_default_connector,
)
from dcpy.lifecycle.builds.models import BuildMetadata
from dcpy.lifecycle.stores.locations import Location
from dcpy.lifecycle.stores.models import LAYOUT, BuildKey, DraftKey
from dcpy.utils import s3_metadata
from dcpy.utils.logging import logger


def set_metadata_field(md_path: Path, field: str, value: Any) -> str:
    """Set one field of a local build_metadata.json, before it's pushed: metadata is written
    once, with the files, never rewritten in place. Returns the new text."""
    md = json.loads(md_path.read_text())
    md[field] = value
    text = json.dumps(md, indent=4)
    md_path.write_text(text)
    return text


def _generate_metadata() -> dict[str, str]:
    """Generates "standard" s3 metadata for our files"""
    return s3_metadata.standard()


def build_exists(product: str, build: str):
    return build in get_builds_default_connector().list_versions(
        product, sort_desc=True
    )


def get_build_metadata(product: str, build: str) -> BuildMetadata:
    """Retrieve build metadata using builds connector."""
    builds_conn = get_builds_default_connector()
    assert build_exists(product, build), (
        f"No build exists for product={product}, build={build}"
    )
    with TemporaryDirectory() as temp_dir:
        result = builds_conn.pull_versioned(
            key=product,
            version=build,
            filepath="build_metadata.json",
            destination_path=Path(temp_dir),
        )
        metadata_path = result.get("path")
        if not metadata_path or not Path(metadata_path).exists():
            raise FileNotFoundError(f"Build metadata not found for {product}/{build}")

        return BuildMetadata(**yaml.safe_load(open(metadata_path).read()))


def _copy_to_draft(
    product: str,
    build: str,
    draft_version: str,
    draft_revision_label: str,
    metadata_file_dir: Path | None = None,
) -> None:
    """Copy all files from build to draft using connectors, in one push to a new revision.
    The draft's build_metadata.json gets its revision name and the build's id before the push,
    so it's written once, with the files.

    Note: draft_version is in the form of {dataset version}.{revision num and label}
    e.g. 24v1.1-my-build, where 24v1 is dataset version, and 1-my-build is the
    revision and label.
    """
    with TemporaryDirectory() as temp_dir:
        temp_path = Path(temp_dir)

        # Pull the whole build (every stage folder) to temp
        get_builds_default_connector().pull_versioned(
            key=product,
            version=build,
            destination_path=temp_path,
            connector_args={"build_note": build},
            stage=None,
        )

        md_path = temp_path / LAYOUT.CONTENT_STAGE / "build_metadata.json"
        set_metadata_field(md_path, "draft_revision_name", draft_revision_label)
        md_text = set_metadata_field(md_path, "build_id", build)
        if metadata_file_dir:
            (metadata_file_dir / "build_metadata.json").write_text(md_text)

        # Push it to the draft, stage folders and all
        get_drafts_default_connector().push_versioned(
            key=product,
            version=draft_version,
            source_path=temp_path,
        )

    logger.info(f"Copied build {product}/{build} to draft {product}/{draft_version}")


def upload(
    output_path: Path,
    product: str,
    build: str | None = None,
) -> BuildKey:
    """
    Uploads a product build using the configured builds connector.

    Args:
        output_path: Path to local output folder to upload
        product: Name of data product
        build: Label of build (defaults to BUILD_NAME env var)

    Returns:
        BuildKey: The key for the uploaded build

    Raises:
        FileNotFoundError: If the provided output_path does not exist.
        ValueError: If the build name is not provided and cannot be found in environment variables.
    """
    if not output_path.is_dir():
        raise FileNotFoundError(f"Path {output_path} should exist and be a dir")

    build_name = build or BUILD_NAME
    if not build_name:
        raise ValueError(
            f"Build name supplied via CLI or the env var 'BUILD_NAME' cannot be '{build_name}'."
        )

    build_key = BuildKey.from_build_id(product, build_name)
    meta = _generate_metadata()

    logger.info(f"Uploading {output_path} to build {product}/{build_name}")
    result = get_builds_default_connector().push_versioned(
        key=product,
        version=build_name,
        build_path=output_path,
        connector_args={"build_note": build_name, "metadata": meta},
    )

    logger.info(f"Successfully uploaded build: {result}")
    return build_key


def promote_to_draft(
    product: str,
    build: str,
    # keep_build: bool = True, # TODO: implement delete
    draft_revision_summary: str = "",
    metadata_file_dir: Path | None = None,
    version: str | None = None,
) -> DraftKey:
    """
    Promotes a product build to draft using the configured connectors.

    Args:
        product: Name of data product
        build: Label of build to promote
        keep_build: Whether to keep the original build after promotion
        draft_revision_summary: Summary description for the draft revision
        metadata_file_dir: Optional dir to save metadata file after promotion
        version: Optional dataset version (if not provided, will be read from build metadata)

    Returns:
        DraftKey: The key for the created draft

    Raises:
        FileNotFoundError: If the build does not exist.
        ValueError: If required metadata is missing.
    """
    logger.info(f"Promoting {product} {build} to draft")
    if get_builds_default_connector().resource_exists(product, build, "failed"):
        raise ValueError(f"Build {product} {build} failed, so it can't be promoted")

    if version is None:
        version = get_build_metadata(product, build).version
    draft_revision_number = (
        len(drafts.get_dataset_version_revisions(product, version)) + 1
    )
    draft_revision_label = versions.DraftVersionRevision(
        draft_revision_number, draft_revision_summary
    ).label

    # promote from build to draft
    draft_key = DraftKey(product, version, draft_revision_label)
    draft_version_revision = f"{version}.{draft_revision_label}"
    _copy_to_draft(
        product,
        build,
        draft_version_revision,
        draft_revision_label,
        metadata_file_dir=metadata_file_dir,
    )

    logger.info(f"Promoted {product} to drafts as {version}/{draft_revision_label}")

    # TODO: Implement build deletion via connector
    # if not keep_build:
    #     logger.info(
    #         f"Would delete build {product}/{build} (deletion not implemented yet)"
    #     )

    return draft_key


# File Query Functions (for QA apps)


def build_path(product: str, build: str, filepath: str = "") -> str:
    """The key of a build's `build/` folder (with `filepath` appended) in the builds store."""
    conn = get_builds_default_connector()
    path = (
        conn.version_path(product, build)
        if hasattr(conn, "version_path")
        else BuildKey.from_build_id(product, build).path
    )
    return f"{path}/{filepath}" if filepath else path


def list_builds(product: str) -> list[str]:
    """List all builds for a product."""
    return get_builds_default_connector().list_versions(product, sort_desc=True)


def build_location(product: str, build: str) -> Location:
    """A build's output (its `build/` folder: the transform's output, with its lock file and
    build_metadata.json) in the builds store, as a stage location (stores.locations). Raises
    for a build that isn't there, or that failed."""
    from dcpy.lifecycle import config as lifecycle_config
    from dcpy.lifecycle.stores import locations

    conn = get_builds_default_connector()
    if not build_exists(product, build):
        raise FileNotFoundError(f"{product} has no build {build}")
    if conn.resource_exists(product, build, "failed"):
        raise ValueError(f"Build {product} {build} failed: there's no output to use")
    name = lifecycle_config.connector_name("builds", "default_builds_connector")
    return locations.location(name, product, build, "build")


def read_csv(product: str, build: str, filepath: str, **kwargs) -> pd.DataFrame:
    """Read CSV file from a build.

    Args:
        product: Product name
        build: Build name
        filepath: Path to CSV file within the build
        **kwargs: Additional arguments passed to pd.read_csv()

    Returns:
        DataFrame containing the CSV data
    """
    connector = get_builds_default_connector()
    with tempfile.NamedTemporaryFile(suffix=".csv", delete=False) as tmp:
        tmp_path = Path(tmp.name)

    try:
        result = connector.pull_versioned(
            key=product,
            version=build,
            filepath=filepath,
            destination_path=tmp_path,
        )
        return pd.read_csv(result["path"], **kwargs)
    finally:
        if tmp_path.exists():
            tmp_path.unlink()


def read_parquet(product: str, build: str, filepath: str, **kwargs) -> pd.DataFrame:
    """Read Parquet file from a build.

    Args:
        product: Product name
        build: Build name
        filepath: Path to Parquet file within the build
        **kwargs: Additional arguments passed to pd.read_parquet()

    Returns:
        DataFrame containing the Parquet data
    """
    connector = get_builds_default_connector()
    with tempfile.NamedTemporaryFile(suffix=".parquet", delete=False) as tmp:
        tmp_path = Path(tmp.name)

    try:
        result = connector.pull_versioned(
            key=product,
            version=build,
            filepath=filepath,
            destination_path=tmp_path,
        )
        return pd.read_parquet(result["path"], **kwargs)
    finally:
        if tmp_path.exists():
            tmp_path.unlink()


def get_file(product: str, build: str, filepath: str) -> bytes:
    """Get raw file contents from a build.

    Args:
        product: Product name
        build: Build name
        filepath: Path to file within the build

    Returns:
        Raw bytes of the file
    """
    connector = get_builds_default_connector()
    with TemporaryDirectory() as temp_dir:
        result = connector.pull_versioned(
            key=product,
            version=build,
            filepath=filepath,
            destination_path=Path(temp_dir),
        )
        with open(result["path"], "rb") as f:
            return f.read()


def get_filenames(product: str, build: str) -> list[str]:
    """Get list of all filenames in a build.

    Args:
        product: Product name
        build: Build name

    Returns:
        List of filenames in the build
    """
    # This requires listing objects in the connector's storage
    # We'll need to pull the entire build directory to list files
    # For now, raise NotImplementedError as this needs connector support
    raise NotImplementedError(
        "get_filenames() requires connector-level support for listing objects. "
        "Use the connector directly if you need this functionality."
    )


def get_source_data_versions(product: str, build: str) -> pd.DataFrame:
    """Get source data versions from a build.

    Args:
        product: Product name
        build: Build name

    Returns:
        DataFrame with source data versions
    """
    # Builds exported through lifecycle keep it in attachments/
    try:
        df = read_csv(product, build, "source_data_versions.csv", dtype=str)
    except FileNotFoundError:
        df = read_csv(product, build, "attachments/source_data_versions.csv", dtype=str)

    return drafts.normalize_source_data_versions(df)


def read_shapefile(product: str, build: str, filepath: str) -> gpd.GeoDataFrame:
    """Read shapefile from a build.

    Args:
        product: Product name
        build: Build name
        filepath: Path to shapefile (typically .shp.zip) within the build

    Returns:
        GeoDataFrame containing the shapefile data
    """
    import geopandas as gpd

    connector = get_builds_default_connector()
    with tempfile.NamedTemporaryFile(suffix=".shp.zip", delete=False) as tmp:
        tmp_path = Path(tmp.name)

    try:
        result = connector.pull_versioned(
            key=product,
            version=build,
            filepath=filepath,
            destination_path=tmp_path,
        )
        return gpd.read_file(result["path"])
    finally:
        if tmp_path.exists():
            tmp_path.unlink()


def get_zip(product: str, build: str, filepath: str) -> ZipFile:
    """Get ZipFile object from a build.

    Args:
        product: Product name
        build: Build name
        filepath: Path to zip file within the build

    Returns:
        ZipFile object
    """
    file_bytes = get_file(product, build, filepath)
    from io import BytesIO

    return ZipFile(BytesIO(file_bytes))

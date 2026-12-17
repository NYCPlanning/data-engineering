# Deferred annotation evaluation: read_shapefile()'s return type references geopandas,
# but the import itself is lazy (inside the function) so this module - and everything
# that imports it, including dcpy.lifecycle.builds's own __init__ - stays importable
# without geopandas/GDAL installed unless read_shapefile() is actually called. The
# TYPE_CHECKING import below is only for mypy/pyright; it's never evaluated at runtime.
from __future__ import annotations

import tempfile
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import TYPE_CHECKING
from zipfile import ZipFile

import pandas as pd
import yaml

from dcpy.lifecycle import product_versions, versions
from dcpy.lifecycle.approvals import Approval
from dcpy.lifecycle.builds import connector as build_conns
from dcpy.lifecycle.builds.artifacts.builds import set_metadata_field
from dcpy.lifecycle.builds.artifacts.drafts import (
    get_dataset_version_revisions,
    resolve_full_version,
)
from dcpy.lifecycle.builds.connector import (
    get_published_default_connector,
)
from dcpy.lifecycle.builds.models import BuildMetadata
from dcpy.lifecycle.stores.models import LAYOUT, PublishKey
from dcpy.utils.logging import logger

if TYPE_CHECKING:
    import geopandas as gpd

# connector = get_published_default_connector()

BUILD_METADATA_FILE = "build_metadata.json"


def download(product: str, version: str) -> Path:
    """Download a published build to a temporary location.

    Args:
        product: Product name
        version: Version string

    Returns:
        Path to the downloaded build directory
    """
    connector = get_published_default_connector()
    temp_dir = Path(tempfile.mkdtemp())

    connector.pull_versioned(
        key=product,
        version=version,
        destination_path=temp_dir,
        stage=LAYOUT.CONTENT_STAGE,
    )

    logger.info(f"Downloaded published build {product}/{version} to {temp_dir}")
    return temp_dir


def get_freshest_version(product: str) -> str:
    """The highest published version of `product`, by version order."""
    return versions.freshest(get_versions(product), key=product)


def get_versions(product: str) -> list[str]:
    """Get published versions using published connector."""
    return get_published_default_connector().list_versions(product, sort_desc=True)


def get_previous_version(
    product: str, version: str | versions.Version
) -> versions.Version:
    """Get previous version using published connector."""
    # Normalize version input
    match version:
        case str():
            version_obj = versions.parse(version)
        case versions.Version():
            version_obj = version

    # Get published versions using connector
    published_version_strings = get_versions(product)
    logger.info(f"Published versions of {product}: {published_version_strings}")

    published_versions = [versions.parse(v) for v in published_version_strings]
    published_versions.sort()

    if len(published_versions) == 0:
        raise LookupError(f"No published versions found for {product}")

    if version_obj in published_versions:
        index = published_versions.index(version_obj)
        if index == 0:
            raise LookupError(
                f"{product} - {version} is the oldest published version, and has no previous"
            )
        else:
            return published_versions[index - 1]
    else:
        latest = published_versions[-1]
        if version_obj > latest:
            return latest
        else:
            raise LookupError(
                f"{product} - {version} is not published and appears to be 'older' than latest published version. Cannot determine previous."
            )


def fetch_metadata_file(product: str, folder_version: str, out_path: Path):
    """Pulls the metadata file for a product."""
    meta_path = build_conns.get_published_default_connector().pull_versioned(
        key=product,
        version=folder_version,
        filepath=BUILD_METADATA_FILE,
        destination_path=out_path,
    )
    return Path(meta_path.get("path")) / BUILD_METADATA_FILE


def fetch_version_from_metadata(product: str, folder_version: str):
    with TemporaryDirectory() as tmp_dir_str:
        md_dir = Path(tmp_dir_str)
        fetch_metadata_file(product, folder_version, md_dir)
        return BuildMetadata(
            **yaml.safe_load(open(Path(md_dir) / BUILD_METADATA_FILE).read())
        ).version


def validate_or_patch_version(
    product: str,
    version: str,
    is_patch: bool,
) -> str:
    """Given input arguments, determine the publish version, bumping it if necessary."""
    published_versions = get_versions(product=product)

    # Filters existing published versions for same version (patched or non-patched)
    published_same_version = versions.group_versions_by_base(
        version, published_versions
    )
    version_already_published = version in published_same_version

    if version_already_published:
        if is_patch:
            latest_version = published_same_version[-1]
            patched_version = versions.bump(
                previous_version=latest_version,
                bump_type=versions.VersionSubType.patch,
                bump_by=1,
            ).label
            assert patched_version not in published_versions  # sanity check
            return patched_version
        else:
            raise ValueError(
                f"Version '{version}' already exists in published folder and patch wasn't selected"
            )

    logger.info(f"Predicted version in publish folder: {version}")
    return version


def _copy_draft_to_published(
    product: str,
    draft_version_revision: str,
    publish_version: str,
    is_patch: bool = False,
    approval: Approval | None = None,
) -> None:
    """Copy all files from draft to published using connectors, in one push to a new version.
    Before the push, a patch's build_metadata.json gets its version, and `approval` (the
    draft's) when there is one, so it's written once, with the files."""
    drafts_conn = build_conns.get_drafts_default_connector()
    with TemporaryDirectory() as tmp_dir_str:
        tmp_dir = Path(tmp_dir_str)

        # Pull entire draft folder to temp
        drafts_conn.pull_versioned(
            key=product, version=draft_version_revision, destination_path=tmp_dir
        )
        if is_patch:
            logger.info(
                f"Patching metadata version {draft_version_revision} -> {publish_version}"
            )
        _push_published(
            product, tmp_dir, publish_version, is_patch=is_patch, approval=approval
        )
        logger.info(
            f"Copied draft {product}/{draft_version_revision} to published {product}/{publish_version}"
        )


def _push_published(
    product: str,
    folder: Path,
    publish_version: str,
    is_patch: bool = False,
    approval: Approval | None = None,
    build_id: str | None = None,
) -> None:
    """Push a local copy of a build's stage folders to a new published version, after setting
    its build_metadata.json's version (a patch's), approval and build id, when given."""
    md_path = folder / LAYOUT.CONTENT_STAGE / BUILD_METADATA_FILE
    if is_patch:
        set_metadata_field(md_path, "version", publish_version)
    if approval:
        set_metadata_field(md_path, "approval", approval.model_dump(mode="json"))
    if build_id:
        set_metadata_field(md_path, "build_id", build_id)
    build_conns.get_published_default_connector().push_versioned(
        key=product, version=publish_version, source_path=str(folder)
    )


def publish(
    product: str,
    version: str,
    draft_revision_num: int = 0,
    is_patch: bool = False,
    metadata_file_dir: Path | None = None,
    skip_version_validation: bool = False,
    approval: Approval | None = None,
) -> PublishKey:
    """
    Publishes a draft to the published datastore using connectors.

    Args:
        product: Data product name
        version: Data product release version
        draft_revision_num: Draft revision number to publish (if 0, uses latest)
        is_patch: Whether to create a patched version if version already exists
        metadata_file_dir: dir to download metadata after publishing
        skip_version_validation: Publish the draft's version as is, without parsing the
            published versions (useful when the published folder has old/invalid versions).
            An already-published version is still refused.
        approval: The draft's approval, recorded in the published build_metadata.json.

    Returns:
        PublishKey: The key for the published version

    Raises:
        FileNotFoundError: If the draft does not exist.
        ValueError: If version validation fails.
    """
    logger.info(f"Publishing {product} version {version}")

    # Get the full draft version information
    if draft_revision_num == 0:
        # If no specific revision requested, get the latest revision
        revisions = get_dataset_version_revisions(product, version)
        assert revisions, f"No revisions for {product}, {version}"
        latest_revision = revisions[0]
        draft_key = resolve_full_version(
            product, version, full_revision=latest_revision
        )
    else:
        draft_key = resolve_full_version(
            product, version, revision_num=draft_revision_num
        )

    # Validate and determine final version to publish
    if skip_version_validation:
        publish_version = draft_key.dataset_version
        logger.info(f"Skipping version validation, using: {publish_version}")
        if publish_version in get_versions(product):
            raise ValueError(
                f"Version '{publish_version}' of {product} is already published. "
                "Published versions are immutable: publish a patch (is_patch) instead."
            )
    else:
        publish_version = validate_or_patch_version(
            product, draft_key.dataset_version, is_patch
        )
    # Never publish a version outside the product's declared scheme.
    product_versions.validate_version(product, publish_version)
    logger.info(f"Publishing {draft_key} as version {publish_version}")

    _copy_draft_to_published(
        product,
        draft_version_revision=f"{draft_key.dataset_version}.{draft_key.revision}",
        publish_version=publish_version,
        is_patch=(version != publish_version),
        approval=approval,
    )

    # Download metadata if requested
    if metadata_file_dir:
        md_file_path = fetch_metadata_file(
            product, folder_version=publish_version, out_path=metadata_file_dir
        )
        logger.info(f"Pulled build_metadata.json to {md_file_path}")

    logger.info(f"Successfully published {product} version {publish_version}")
    return PublishKey(product, publish_version)


def publish_build(product: str, build_id: str, is_patch: bool = False) -> PublishKey:
    """Publish a build straight away, with no draft: a collected product's
    (dcpy.lifecycle.builds.collect), whose approval (the handover) its build metadata already
    holds. The whole build, every stage folder, as a draft would be.

    Published versions are immutable: an already-published version raises unless `is_patch`,
    which publishes the next patch version."""
    from dcpy.lifecycle.stores.models import parse_build_id

    _, version = parse_build_id(build_id)
    publish_version = validate_or_patch_version(product, version, is_patch)
    product_versions.validate_version(product, publish_version)
    logger.info(f"Publishing build {product}/{build_id} as version {publish_version}")
    with TemporaryDirectory() as tmp_dir_str:
        tmp_dir = Path(tmp_dir_str)
        build_conns.get_builds_default_connector().pull_versioned(
            key=product, version=build_id, destination_path=tmp_dir, stage=None
        )
        _push_published(
            product,
            tmp_dir,
            publish_version,
            is_patch=(version != publish_version),
            build_id=build_id,
        )
    logger.info(f"Successfully published {product} version {publish_version}")
    return PublishKey(product, publish_version)


# File Query Functions (for QA apps)


def get_metadata(product: str, version: str) -> BuildMetadata:
    """Get metadata from a published version.

    Args:
        product: Product name
        version: Version string

    Returns:
        BuildMetadata object
    """
    connector = get_published_default_connector()
    with TemporaryDirectory() as temp_dir:
        result = connector.pull_versioned(
            key=product,
            version=version,
            filepath=BUILD_METADATA_FILE,
            destination_path=Path(temp_dir),
        )
        metadata_path = result.get("path")
        if not metadata_path or not Path(metadata_path).exists():
            raise FileNotFoundError(f"Build metadata not found for {product}/{version}")

        return BuildMetadata(**yaml.safe_load(open(metadata_path).read()))


def read_csv(product: str, version: str, filepath: str, **kwargs) -> pd.DataFrame:
    """Read CSV file from a published version.

    Args:
        product: Product name
        version: Version string
        filepath: Path to CSV file within the version
        **kwargs: Additional arguments passed to pd.read_csv()

    Returns:
        DataFrame containing the CSV data
    """
    connector = get_published_default_connector()
    with tempfile.NamedTemporaryFile(suffix=".csv", delete=False) as tmp:
        tmp_path = Path(tmp.name)

    try:
        result = connector.pull_versioned(
            key=product,
            version=version,
            filepath=filepath,
            destination_path=tmp_path,
        )
        return pd.read_csv(result["path"], **kwargs)
    finally:
        if tmp_path.exists():
            tmp_path.unlink()


def read_parquet(product: str, version: str, filepath: str, **kwargs) -> pd.DataFrame:
    """Read Parquet file from a published version.

    Args:
        product: Product name
        version: Version string
        filepath: Path to Parquet file within the version
        **kwargs: Additional arguments passed to pd.read_parquet()

    Returns:
        DataFrame containing the Parquet data
    """
    connector = get_published_default_connector()
    with tempfile.NamedTemporaryFile(suffix=".parquet", delete=False) as tmp:
        tmp_path = Path(tmp.name)

    try:
        result = connector.pull_versioned(
            key=product,
            version=version,
            filepath=filepath,
            destination_path=tmp_path,
        )
        return pd.read_parquet(result["path"], **kwargs)
    finally:
        if tmp_path.exists():
            tmp_path.unlink()


def get_file(product: str, version: str, filepath: str) -> bytes:
    """Get raw file contents from a published version.

    Args:
        product: Product name
        version: Version string
        filepath: Path to file within the version

    Returns:
        Raw bytes of the file
    """
    connector = get_published_default_connector()
    with TemporaryDirectory() as temp_dir:
        result = connector.pull_versioned(
            key=product,
            version=version,
            filepath=filepath,
            destination_path=Path(temp_dir),
        )
        with open(result["path"], "rb") as f:
            return f.read()


def read_shapefile(product: str, version: str, filepath: str) -> gpd.GeoDataFrame:
    """Read shapefile from a published version.

    Args:
        product: Product name
        version: Version string
        filepath: Path to shapefile (typically .shp.zip) within the version

    Returns:
        GeoDataFrame containing the shapefile data
    """
    import geopandas as gpd

    connector = get_published_default_connector()
    with tempfile.NamedTemporaryFile(suffix=".shp.zip", delete=False) as tmp:
        tmp_path = Path(tmp.name)

    try:
        result = connector.pull_versioned(
            key=product,
            version=version,
            filepath=filepath,
            destination_path=tmp_path,
        )
        return gpd.read_file(result["path"])
    finally:
        if tmp_path.exists():
            tmp_path.unlink()


def get_zip(product: str, version: str, filepath: str) -> ZipFile:
    """Get ZipFile object from a published version.

    Args:
        product: Product name
        version: Version string
        filepath: Path to zip file within the version

    Returns:
        ZipFile object
    """
    file_bytes = get_file(product, version, filepath)
    from io import BytesIO

    return ZipFile(BytesIO(file_bytes))


def get_filenames(product: str, version: str) -> list[str]:
    """Get list of all filenames in a published version.

    Args:
        product: Product name
        version: Version string

    Returns:
        List of filenames in the version
    """
    # This requires listing objects in the connector's storage
    raise NotImplementedError(
        "get_filenames() requires connector-level support for listing objects. "
        "Use the connector directly if you need this functionality."
    )


def get_source_data_versions(product: str, version: str) -> pd.DataFrame:
    """Get source data versions from a published version.

    Args:
        product: Product name
        version: Version string

    Returns:
        DataFrame with source data versions
    """
    df = read_csv(product, version, "source_data_versions.csv", dtype=str)

    # Transform columns (handles both old and new formats)
    rename_map = {}
    if "schema_name" in df.columns:
        rename_map["schema_name"] = "datalibrary_name"
    elif "dataset" in df.columns:
        rename_map["dataset"] = "datalibrary_name"

    if "v" in df.columns:
        rename_map["v"] = "version"

    if rename_map:
        df.rename(columns=rename_map, inplace=True)

    df.sort_values(by=["datalibrary_name"], ascending=True, inplace=True)
    df.set_index("datalibrary_name", inplace=True)

    return df

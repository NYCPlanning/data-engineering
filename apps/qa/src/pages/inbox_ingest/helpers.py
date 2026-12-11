from dataclasses import dataclass
from pathlib import Path

from streamlit.runtime.uploaded_file_manager import UploadedFile

from dcpy.connectors.s3 import S3Connector
from dcpy.lifecycle.connector_registry import connectors
from dcpy.lifecycle.ingest import get_template_directory, list_ingest_templates
from dcpy.lifecycle.ingest.connectors import get_processed_datastore_connector
from dcpy.lifecycle.ingest.models import DataSourceDefinition
from dcpy.lifecycle.ingest.plan import read_definition_file
from dcpy.utils import s3

# The connector `type: inbox` template sources read through: the recipes bucket's inbox
# (dcpy.gde registers it on RECIPES_BUCKET and INBOX_ROOT_FOLDER).
INBOX_CONNECTOR = "inbox"

# A template opts into this upload flow just by pointing its inbox key under this prefix - no
# separate registry of "inbox-enabled" datasets to keep in sync.
INBOX_MARKER = "qa_app/inbox/"


def inbox_connector() -> S3Connector:
    return connectors[INBOX_CONNECTOR, S3Connector]


def list_inbox_datasets() -> list[str]:
    """Ingest template ids whose `inbox` source key lives under qa_app/inbox/."""
    return sorted(
        template.name
        for template in list_ingest_templates()
        if f"key: {INBOX_MARKER}" in template.path.read_text()
    )


@dataclass
class ResolvedInboxUpload:
    bucket: str
    key: str
    # Id to check on the *processed* datastore connector for "has this version already been
    # fully ingested" - a source-with-many-downstream-datasets template (e.g. a multi-layer
    # gdb) archives the raw file under a timestamp, not the version typed in here, so the
    # clean version string only ever shows up on its downstream datasets. Any one of them
    # works as a stand-in, since they're all archived together in the same ingest run.
    processed_check_id: str


def _read_definition(dataset_id: str, version: str):
    template_path = get_template_directory() / f"{dataset_id}.yml"
    return read_definition_file(template_path, version=version)


def _processed_check_id(definition) -> str:
    return (
        definition.datasets[0].id
        if isinstance(definition, DataSourceDefinition)
        else definition.id
    )


def _inbox_source(definition, dataset_id: str):
    source = definition.source
    if source.type != INBOX_CONNECTOR:
        raise ValueError(
            f"Ingest template '{dataset_id}' reads a '{source.type}' source, not '{INBOX_CONNECTOR}'"
        )
    return source


def list_inbox_versions(dataset_id: str) -> list[str]:
    """Versions already uploaded to this dataset's inbox folder, newest first.

    Sorted case-insensitively: version casing isn't normalized on upload (datasets can have
    their own conventions), but a stray different-cased version shouldn't sort as if it were
    a wildly different value than its same-letters counterpart - e.g. "26a" and "26A" should
    land next to each other, not at opposite ends of the list.
    """
    bucket, prefix = inbox_connector().locate(f"{INBOX_MARKER}{dataset_id}/")
    return sorted(s3.get_subfolders(bucket, prefix), key=str.lower, reverse=True)


def resolve_destination(dataset_id: str, version: str) -> ResolvedInboxUpload:
    """Resolve where this dataset+version's ingest template expects its source uploaded."""
    definition = _read_definition(dataset_id, version)
    source = _inbox_source(definition, dataset_id)
    bucket, key = inbox_connector().locate(source.key)
    return ResolvedInboxUpload(
        bucket=bucket,
        key=key,
        processed_check_id=_processed_check_id(definition),
    )


def expected_filename(key: str) -> str:
    return Path(key).name


class VersionInInboxError(FileExistsError):
    """The inbox already has this version. Uploads never replace a file."""


def is_in_inbox(resolved: ResolvedInboxUpload) -> bool:
    """True if the inbox has the file, or anything else in the file's version folder."""
    return s3.object_exists(resolved.bucket, resolved.key) or s3.folder_exists(
        resolved.bucket, str(Path(resolved.key).parent)
    )


def is_fully_ingested(dataset_id: str, version: str) -> bool:
    """True if this version has already been archived to the processed datastore."""
    definition = _read_definition(dataset_id, version)
    check_id = _processed_check_id(definition)
    return get_processed_datastore_connector().version_exists(check_id, version)


def upload(resolved: ResolvedInboxUpload, uploaded_file: UploadedFile) -> None:
    """Push the uploaded file straight to its resolved inbox location. Refuses a version
    the inbox already has (VersionInInboxError): an upload never replaces a file.

    UploadedFile is itself an in-memory file object (a BytesIO subclass) Streamlit already
    buffers, so this pushes it directly rather than copying it into a second buffer first -
    worth avoiding now that uploads run up to a couple GB. Nothing is written to disk here,
    so there's nothing to clean up afterward either.
    """
    if is_in_inbox(resolved):
        raise VersionInInboxError(
            f"s3://{resolved.bucket}/{resolved.key} already exists, or its version folder "
            "does. Uploads never replace a file: pick a new version."
        )
    s3.upload_file_obj(uploaded_file, resolved.bucket, resolved.key)

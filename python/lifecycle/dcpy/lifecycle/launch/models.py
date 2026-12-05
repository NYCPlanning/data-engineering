"""One request model per job a person can launch: ingest, build, publish, distribute.

Every launcher (the CLI, an orchestrator's job config, a web form built from the JSON schema)
builds one of these, so the same validation runs no matter where a run starts. Fields stay
plain (str, bool, int, lists of str, literals) so any of them can mirror the model."""

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from dcpy.utils.s3 import ACL


class _Request(BaseModel):
    model_config = ConfigDict(extra="forbid")


class IngestRequest(_Request):
    """Ingest one template: extract its source, archive raw and processed datasets."""

    template: str = Field(description="Ingest template id (file stem in TEMPLATE_DIR)")
    version: str | None = Field(
        None,
        description="Version to archive. Required by templates with a {{ version }} "
        "placeholder; otherwise derived from the source when blank.",
    )
    overwrite: bool = Field(
        False,
        description="Replace the archived version if it exists. Requires a version.",
    )
    mode: str | None = Field(
        None, description="Preprocessing mode, if the template has one"
    )
    latest: bool = Field(
        False, description="Also write the version to the latest folder"
    )
    push: bool = Field(
        False, description="Archive to the recipes store (off: local only)"
    )
    output_csv: bool = Field(
        False, description="Write a csv locally as well as parquet"
    )

    @model_validator(mode="after")
    def _overwrite_needs_version(self):
        # The recipes store isn't versioned, so naming the version is what keeps an overwrite
        # from replacing whichever version the source happened to report.
        if self.overwrite and not self.version:
            raise ValueError(
                "overwrite requires an explicit version, so replacing archived data is deliberate."
            )
        return self


class BuildRequest(_Request):
    """Build one product: plan, load, transform, export."""

    product: str = Field(description="Product directory under products/")
    version: str | None = Field(
        None, description="Version to build. Blank: the version the recipe resolves."
    )
    recipe_file: str = Field(
        "recipe", description="Recipe file in the product directory, without .yml"
    )
    # readOnly: forms show it but don't offer it until builds can run from a ref.
    git_ref: str | None = Field(
        default=None,
        description="Branch or SHA to build from. Not supported yet.",
        json_schema_extra={"readOnly": True},
    )

    @field_validator("git_ref")
    @classmethod
    def _git_ref_not_supported(cls, v: str | None) -> str | None:
        if v is not None:
            raise ValueError(
                "git_ref is not supported yet: builds run from the deployed code."
            )
        return v


class PublishRequest(_Request):
    """Publish one draft: copy it to the published folder."""

    product: str = Field(
        description="Product name in the publishing store, e.g. db-pluto"
    )
    version: str = Field(description="Draft version to publish")
    draft_revision_num: int | None = Field(
        None, ge=1, description="Draft revision to publish. Blank: the latest."
    )
    acl: ACL = Field(description="Access level of the published files")
    latest: bool = Field(False, description="Also publish to the latest folder")
    is_patch: bool = Field(
        False, description="Publish as a patch version if the version exists"
    )
    download_metadata: bool = Field(
        False, description="Download build_metadata.json after publishing"
    )


class DistributeRequest(_Request):
    """Package a product's datasets and push them to their destinations."""

    product: str = Field(description="Product name in product metadata, e.g. pluto")
    source: str = Field(description="Package source id, e.g. bytes")
    destination_ids: list[str] = Field(
        default_factory=list, description="Destination ids. Empty: no filter."
    )
    datasets: list[str] = Field(
        default_factory=list, description="Dataset ids. Empty: every dataset."
    )
    destination_tags: list[str] = Field(
        default_factory=list, description="Destination tags to filter for"
    )
    destination_types: list[str] = Field(
        default_factory=list,
        description="Destination types to filter for, e.g. open_data",
    )
    publish: bool = Field(
        False, description="Publish the Socrata revision, or leave it open"
    )
    metadata_only: bool = Field(
        False, description="Only push metadata (including attachments)"
    )
    validate_dataset_files: bool = Field(
        False, description="Validate assembled dataset files"
    )
    dry_run: bool = Field(False, description="Only list the destinations")


REQUESTS: dict[str, type[_Request]] = {
    "ingest": IngestRequest,
    "build": BuildRequest,
    "publish": PublishRequest,
    "distribute": DistributeRequest,
}


def json_schemas() -> dict[str, dict]:
    """Each job's request as JSON schema, keyed by job name."""
    return {job: model.model_json_schema() for job, model in REQUESTS.items()}

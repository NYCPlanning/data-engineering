"""One request model per job a person can launch: ingest, build, promote, publish,
package_datasets, distribute, and collect (a product we don't build).

Every launcher (the CLI, an orchestrator's job config, a web form built from the JSON schema)
builds one of these, so the same validation runs no matter where a run starts. Fields stay
plain (str, bool, int, lists of str, literals) so any of them can mirror the model."""

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from dcpy.lifecycle.stores.models import parse_build_id


class _Request(BaseModel):
    model_config = ConfigDict(extra="forbid")


class IngestRequest(_Request):
    """Ingest one template: extract its source, archive raw and processed datasets."""

    template: str = Field(description="Ingest template id (file stem in TEMPLATE_DIR)")
    version: str | None = Field(
        None,
        description="Version to archive under, in the template's version_scheme when it "
        "declares one. Required by templates with a {{ version }} placeholder; otherwise "
        "derived from the source when blank.",
    )
    source_version: str | None = Field(
        None,
        description="The version as the source names it, filling the template's "
        "{{ version }} placeholder when it differs from the archive version (e.g. 2026d for "
        "26d). Blank: the archive version. Requires a version.",
    )
    overwrite: bool = Field(
        False,
        description="Replace the archived version if it exists. Requires a version.",
    )
    mode: str | None = Field(
        None, description="Preprocessing mode, if the template has one"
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

    @model_validator(mode="after")
    def _source_version_needs_version(self):
        if self.source_version and not self.version:
            raise ValueError(
                "source_version requires a version: the version to archive under."
            )
        return self


class BuildRequest(_Request):
    """Build one product: plan, load, transform (and export), package, QA. With `from_build`,
    a new build from an earlier build's transform output: package and QA only
    (dcpy.lifecycle.builds.run.from_build)."""

    product: str = Field(description="Product, e.g. pluto")
    version: str | None = Field(
        None, description="Version to build. Blank: the version the recipe resolves."
    )
    recipe_file: str = Field(
        "recipe", description="Recipe file in the product directory, without .yml"
    )
    config: dict[str, bool | int | float | str] = Field(
        default_factory=dict,
        description="Overrides of the recipe's build config (its `config:` section), by "
        "key. Empty: every key's default.",
    )
    # readOnly: forms show it but don't offer it until builds can run from a ref.
    git_ref: str | None = Field(
        default=None,
        description="Branch or SHA to build from. Not supported yet.",
        json_schema_extra={"readOnly": True},
    )
    from_build: str | None = Field(
        default=None,
        description="Build id (`{timestamp}-{version}`) of an earlier build of this product to "
        "build from: its transform output, packaged and QA'd again with the current recipe's "
        "package section and product metadata, as a new build. No plan, load or transform: "
        "the version, inputs and config are the earlier build's.",
    )

    @field_validator("git_ref")
    @classmethod
    def _git_ref_not_supported(cls, v: str | None) -> str | None:
        if v is not None:
            raise ValueError(
                "git_ref is not supported yet: builds run from the deployed code."
            )
        return v

    @field_validator("from_build")
    @classmethod
    def _from_build_is_a_build_id(cls, v: str | None) -> str | None:
        # Only build ids for now. A draft or published version would be another form of this
        # string, resolved by run.from_build to the build folder that version holds.
        if v is not None:
            parse_build_id(v)
        return v

    @model_validator(mode="after")
    def _from_build_sets_version(self):
        """A build from another build has that build's version and config: they made the
        transform output it packages. The version may be left blank (it's filled in) or
        repeated; config must be empty."""
        if self.from_build is None:
            return self
        _, version = parse_build_id(self.from_build)
        if self.version is not None and self.version != version:
            raise ValueError(
                f"from_build {self.from_build} is version {version}, not {self.version}: "
                "leave the version blank."
            )
        if self.config:
            raise ValueError(
                "from_build keeps the earlier build's config: leave config empty."
            )
        self.version = version
        return self


class PromoteRequest(_Request):
    """Promote one uploaded build to a new draft revision of its version."""

    product: str = Field(description="Product, e.g. pluto")
    build_id: str = Field(
        description="Build id, `{timestamp}-{version}` (e.g. 20261205T1432-26v1)"
    )
    summary: str = Field(
        "",
        max_length=50,
        description="Draft revision summary: part of the revision's name, e.g. 2-fixes",
    )
    request_review: bool = Field(
        True,
        description="Ask the approvals source for a review of the new draft, where it's "
        "approved (e.g. a QA issue)",
    )


class PublishRequest(_Request):
    """Publish one draft: copy it to the published folder."""

    product: str = Field(description="Product, e.g. pluto")
    version: str = Field(description="Draft version to publish")
    draft_revision_num: int | None = Field(
        None, ge=1, description="Draft revision to publish. Blank: the latest."
    )
    is_patch: bool = Field(
        False, description="Publish as a patch version if the version exists"
    )


class PackageRequest(_Request):
    """Package a product version's datasets: write each one's package to the published store,
    assembled from a source in product metadata."""

    product: str = Field(description="Product, e.g. pluto")
    source: str = Field(
        description="The destination in each dataset's product metadata to pull the "
        "package's files from, e.g. bytes"
    )
    version: str | None = Field(
        None,
        description="Version to package. Blank: each dataset's current_version in product "
        "metadata.",
    )
    datasets: list[str] = Field(
        default_factory=list,
        description="Dataset ids. Empty: every dataset with the source among its "
        "destinations.",
    )
    validate_dataset_files: bool = Field(
        False, description="Validate the assembled dataset files"
    )


class CollectRequest(_Request):
    """Collect one version of a product we don't build (its recipe says `collect: true`) into
    a build, and publish it, with no draft (dcpy.lifecycle.builds.collect)."""

    product: str = Field(description="Product, e.g. mandatory_inclusionary_housing")
    version: str = Field(description="Version to collect and publish")
    source: str = Field(
        "inbox",
        description="Where to collect from: `inbox` (the upload, published/<product>/"
        "<version>/ in the inbox), or a destination id in product metadata to pull each "
        "dataset's files from, e.g. bytes",
    )


class DistributeRequest(_Request):
    """Push a product version's dataset packages to their destinations."""

    product: str = Field(description="Product, e.g. pluto")
    version: str | None = Field(
        None,
        description="Version to distribute. Blank: each dataset's current_version in "
        "product metadata.",
    )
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
    dry_run: bool = Field(False, description="Only list the destinations")


REQUESTS: dict[str, type[_Request]] = {
    "ingest": IngestRequest,
    "build": BuildRequest,
    "promote": PromoteRequest,
    "publish": PublishRequest,
    "package_datasets": PackageRequest,
    "distribute": DistributeRequest,
    "collect": CollectRequest,
}


def json_schemas() -> dict[str, dict]:
    """Each job's request as JSON schema, keyed by job name."""
    return {job: model.model_json_schema() for job, model in REQUESTS.items()}

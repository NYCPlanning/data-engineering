from dcpy.lifecycle import config
from dcpy.product_metadata.models.metadata.org import OrgMetadata


def load(version: str | None = None, **kwargs) -> OrgMetadata:
    """Product metadata, with `{{ version }}` rendered as `version` in every product's
    metadata: load it with the version being packaged or distributed, and read only that
    product from it. Without one, `{{ version }}` renders as
    dcpy.product_metadata.models.metadata.org.UNVERSIONED."""
    md_path = (
        kwargs.get("org_md_path_override")
        or config.CONF["product_metadata"]["repo_path"]
    )
    if version is not None:
        kwargs["version"] = version
    return OrgMetadata.from_path(
        md_path,
        template_vars=kwargs,
    )

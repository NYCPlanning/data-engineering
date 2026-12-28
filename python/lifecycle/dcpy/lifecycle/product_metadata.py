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


def current_version(
    org_md: OrgMetadata, product: str, dataset: str, destination_id: str | None = None
) -> str | None:
    """A dataset's current version in product metadata: its destination's `current_version`
    when it sets one, else the dataset's."""
    dataset_md = org_md.product(product).dataset(dataset)
    if destination_id:
        destination = dataset_md.get_destination(destination_id)
        if destination.current_version:
            return destination.current_version
    return dataset_md.attributes.current_version


def product_current_version(
    product: str, org_md: OrgMetadata | None = None
) -> str | None:
    """A product's current version: its product metadata's `dataset_defaults.current_version`
    (in product-metadata, from `current_version_<product>` in snippets/strings.yml). None when
    the product sets none, or has no metadata."""
    org_md = org_md or load()
    if product not in org_md.metadata.products:
        return None
    version = org_md.product(product).metadata.dataset_defaults.current_version
    version = str(version).strip() if version is not None else ""
    # An empty snippet renders as the string "None".
    return version if version and version != "None" else None

from dcpy.lifecycle import config
from dcpy.product_metadata.models.metadata.org import OrgMetadata


def load(**kwargs) -> OrgMetadata:
    md_path = (
        kwargs.get("org_md_path_override")
        or config.CONF["product_metadata"]["repo_path"]
    )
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

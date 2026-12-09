"""Valid values for the launch requests' fields, for forms and pickers.

Every request names a product by the same name (dcpy.lifecycle.products): its products/
folder, its product metadata and its publishing prefix."""

from pathlib import Path

from dcpy.configuration import INGEST_DEF_DIR, PRODUCTS_DIR
from dcpy.lifecycle import product_metadata
from dcpy.lifecycle import products as _products
from dcpy.lifecycle.ingest import groups
from dcpy.lifecycle.ingest.models import DatasetDefinition
from dcpy.lifecycle.ingest.plan import get_jinja_vars, read_definition_file
from dcpy.product_metadata.models.metadata.org import OrgMetadata


def products(
    products_dir: Path = PRODUCTS_DIR, org_md: OrgMetadata | None = None
) -> list[str]:
    """Every product: build, publish and distribute all take these names."""
    org_md = org_md or product_metadata.load()
    return [
        p.name for p in _products.list_products(products_dir, org_md.metadata.products)
    ]


def product_folders(
    products_dir: Path = PRODUCTS_DIR, org_md: OrgMetadata | None = None
) -> list[str]:
    """Products with a folder under products/: the ones built, promoted and published here.
    Leaves out products that only have metadata (built elsewhere, only distributed)."""
    org_md = org_md or product_metadata.load()
    return [
        p.name
        for p in _products.list_products(products_dir, org_md.metadata.products)
        if p.folder is not None
    ]


def recipe_files(product: str, products_dir: Path = PRODUCTS_DIR) -> list[str]:
    """Recipe files (without .yml) in a product's directory, e.g. recipe, recipe-minor."""
    product_dir = products_dir / product
    if not product_dir.is_dir():
        raise FileNotFoundError(f"Product directory not found: {product_dir}")
    return sorted(
        p.stem
        for p in product_dir.glob("recipe*.yml")
        if not p.name.endswith(".lock.yml")
    )


def destinations(product: str, org_md: OrgMetadata | None = None) -> list[str]:
    """Destination ids across a product's datasets."""
    org_md = org_md or product_metadata.load()
    paths = org_md.query_product_dataset_destinations(product_ids={product})
    return sorted({p.split(".")[2] for p in paths})


def _destinations(product: str, org_md: OrgMetadata):
    md = org_md.product(product)
    return [d for ds in md.metadata.datasets for d in md.dataset(ds).destinations]


def destination_tags(product: str, org_md: OrgMetadata | None = None) -> list[str]:
    """Tags across a product's destinations."""
    org_md = org_md or product_metadata.load()
    return sorted({t for d in _destinations(product, org_md) for t in d.tags})


def destination_types(product: str, org_md: OrgMetadata | None = None) -> list[str]:
    """Destination types across a product's destinations, e.g. open_data, socrata."""
    org_md = org_md or product_metadata.load()
    return sorted({d.type for d in _destinations(product, org_md)})


def distribute_destinations(
    product: str,
    *,
    datasets: list[str] = [],
    destination_ids: list[str] = [],
    destination_tags: list[str] = [],
    destination_types: list[str] = [],
    org_md: OrgMetadata | None = None,
) -> list[str]:
    """The destinations (product.dataset.destination_id) a distribute request with these
    filters goes to, as its dry run lists them."""
    from dcpy.lifecycle.launch.models import DistributeRequest
    from dcpy.lifecycle.scripts import package_and_distribute

    request = DistributeRequest.model_validate(
        {
            "product": product,
            "source": "",  # doesn't pick destinations
            "datasets": datasets,
            "destination_ids": destination_ids,
            "destination_tags": destination_tags,
            "destination_types": destination_types,
        }
    )
    return package_and_distribute.request_destinations(request, org_md)


def datasets(product: str, org_md: OrgMetadata | None = None) -> list[str]:
    """Dataset ids of a product's metadata."""
    org_md = org_md or product_metadata.load()
    return sorted(org_md.product(product).metadata.datasets)


def ingest_templates(template_dir: Path = INGEST_DEF_DIR) -> list[str]:
    """Ingest template ids: the yml file stems in TEMPLATE_DIR."""
    if not template_dir.is_dir():
        raise FileNotFoundError(f"Ingest template directory not found: {template_dir}")
    return sorted(p.stem for p in template_dir.glob("*.yml"))


def template_takes_version(template: str, template_dir: Path = INGEST_DEF_DIR) -> bool:
    """Whether the template has a {{ version }} placeholder, so a run must name a version."""
    path = template_dir / f"{template}.yml"
    return "version" in get_jinja_vars(path.read_text())


def templates_taking_version(template_dir: Path = INGEST_DEF_DIR) -> list[str]:
    """Ingest templates that need a version."""
    return [
        t
        for t in ingest_templates(template_dir)
        if template_takes_version(t, template_dir)
    ]


def template_modes(template: str, template_dir: Path = INGEST_DEF_DIR) -> list[str]:
    """Preprocessing modes a template's processing steps declare (an ingest's `mode`): a step
    with a mode only runs when the ingest names it. Empty when the template has none."""
    # Any version renders the template: modes don't depend on it. A string, since some
    # templates slice it.
    definition = read_definition_file(template_dir / f"{template}.yml", version="")
    if isinstance(definition, DatasetDefinition):
        steps = definition.ingestion.processing_steps
    else:
        steps = list(definition.dataset_defaults.processing_steps or [])
        for ds in definition.datasets:
            steps += ds.processing_steps
    return sorted({s.mode for s in steps if s.mode})


def ingest_groups() -> dict[str, list[str]]:
    """{group: its templates} for the registered ingest groups."""
    return {name: g.templates for name, g in sorted(groups.groups().items())}


def newest_first(product: str, listed: list[str]) -> list[str]:
    """`listed` versions of `product`, newest first: by version order where they parse in its
    version scheme, then the rest, by name."""
    from dcpy.lifecycle import product_versions

    versioning = product_versions.versioning(product)
    parsed, unparsed = [], []
    for v in listed:
        try:
            parsed.append((versioning.parse(v), v))
        except ValueError:
            unparsed.append(v)
    try:
        ordered = [v for _, v in sorted(parsed, reverse=True)]
    except TypeError:  # versions of mixed schemes, without a declared one
        ordered = sorted((v for _, v in parsed), reverse=True)
    return ordered + sorted(unparsed, reverse=True)


def published_versions(product: str) -> list[str]:
    """`product`'s published versions in the publishing store, newest first: what distribute
    can take."""
    from dcpy.lifecycle.builds.artifacts import listing

    return newest_first(product, listing.list_published(product))

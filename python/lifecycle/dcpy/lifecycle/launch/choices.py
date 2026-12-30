"""Valid values for the launch requests' fields, for forms and pickers.

Every request names a product by the same name (dcpy.lifecycle.products): its products/
folder, its product metadata and its publishing prefix."""

from collections.abc import Callable
from dataclasses import dataclass
from datetime import date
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


def collected_products(products_dir: Path = PRODUCTS_DIR) -> list[str]:
    """Products we don't build, whose builds collect (dcpy.lifecycle.builds.collect)."""
    return [p.name for p in _products.collected(products_dir)]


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
    from dcpy.lifecycle.distribute import requests
    from dcpy.lifecycle.launch.models import DistributeRequest

    request = DistributeRequest.model_validate(
        {
            "product": product,
            "datasets": datasets,
            "destination_ids": destination_ids,
            "destination_tags": destination_tags,
            "destination_types": destination_types,
        }
    )
    return requests.request_destinations(request, org_md)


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


def package_versions(product: str) -> list[str]:
    """The versions `product` has dataset packages for, newest first: what distribute can
    take, published or not."""
    from dcpy.lifecycle.builds.connector import get_published_default_connector
    from dcpy.lifecycle.stores import packages

    store = get_published_default_connector().storage
    return newest_first(
        product, sorted({v for v, _ in packages.list_packages(product, store)})
    )


@dataclass(frozen=True)
class GridVersions:
    """An ingest template's or a product's grid versions, for picking the version to archive
    or build."""

    versions: list[str]  # newest first
    # Done already: archived by every dataset of a template with a grid, or published.
    archived: frozenset[str]
    # A template's: the newest not yet archived whose cycle has started, else the newest. A
    # product's: the first grid version after its newest published one, the next to build.
    default: str | None
    # How a done version is marked: 26c (archived), 26v2 (published).
    done_label: str = "archived"


def _archived_versions(dataset: str) -> list[str]:
    from dcpy.lifecycle.ingest.connectors import get_processed_datastore_connector

    return get_processed_datastore_connector().list_versions(dataset)


def ingest_grid_versions(
    template: str,
    *,
    template_dir: Path = INGEST_DEF_DIR,
    archived: Callable[[str], list[str]] = _archived_versions,
    today: date | None = None,
) -> GridVersions | None:
    """The grid (dcpy.lifecycle.dataset_versions.grid, the rule the product grid follows) of
    the datasets `template` archives, from their archived versions in the ingest datasets
    store. None when none of them has a grid: no declared version_scheme, nothing archived in
    it, or no successor rule. A template's version_scheme covers all its datasets."""
    from dcpy.lifecycle import dataset_versions

    datasets = dataset_versions.datasets_of(template, template_dir)
    versioning = None
    grid: set[str] = set()
    listed: list[set[str]] = []
    for ds in datasets:
        versioning = dataset_versions.versioning(ds, template_dir)
        if not versioning.declared:
            return None
        ds_archived = archived(ds)
        try:
            grid |= set(versioning.grid(ds_archived, today))
        except ValueError:
            return None
        listed.append(set(ds_archived))
    if versioning is None or not grid:
        return None
    newest_first = sorted(grid, key=versioning.parse, reverse=True)
    done = frozenset(v for v in newest_first if all(v in a for a in listed))
    missing = [v for v in newest_first if v not in done]
    started = [v for v in missing if not versioning.upcoming(v, today)]
    return GridVersions(newest_first, done, (started or missing or newest_first)[0])


def newest_published(product: str) -> str | None:
    """`product`'s newest published version (destination_versions.newest_published): what
    package and distribute default to. None when it has none."""
    from dcpy.lifecycle import destination_versions

    return destination_versions.newest_published(product)


def _published(product: str) -> list[str]:
    from dcpy.lifecycle.builds.artifacts import listing

    return listing.list_published(product)


def product_grid_versions(
    product: str,
    *,
    published: Callable[[str], list[str]] = _published,
    today: date | None = None,
) -> GridVersions | None:
    """`product`'s grid (product_versions.grid) from its published versions, newest first, the
    published ones marked. The default is the next version to build: the first grid version
    after its newest published one, or that one's successor (added) past the grid's end. None
    when it has no grid: no declared version_scheme, nothing published in it, or no successor
    rule."""
    from dcpy.lifecycle import product_versions

    versioning = product_versions.versioning(product)
    if not versioning.declared:
        return None
    listed = set(published(product))
    try:
        grid = versioning.grid(listed, today)
    except ValueError:
        return None
    if not grid:
        return None
    newest = sorted(grid, key=versioning.parse, reverse=True)
    done = frozenset(v for v in newest if v in listed)
    latest = max(
        (versioning.parse(v) for v in listed if _in_scheme(versioning, v)),
        default=None,
    )
    upcoming = [v for v in newest if latest is None or versioning.parse(v) > latest]
    if upcoming or latest is None:
        default = upcoming[-1]
    else:
        # Published through the end of the grid: the newest one's successor.
        default = versioning.next(latest).label
        newest.insert(0, default)
    return GridVersions(newest, done, default, done_label="published")


def _in_scheme(versioning, version: str) -> bool:
    try:
        versioning.parse(version)
        return True
    except ValueError:
        return False


def validate_version(
    job: str, subject: str, version: str, template_dir: Path = INGEST_DEF_DIR
) -> None:
    """ValueError when `version` isn't in the version_scheme the run's subject declares: an
    ingest template's (each of its datasets'), else the product's. Patches are in a scheme
    (26v2.1.1), and anything is when none is declared. The checks planning, publishing and
    archiving run, so a form can say so before launching."""
    from dcpy.lifecycle import dataset_versions, product_versions

    if job == "ingest":
        for ds in dataset_versions.datasets_of(subject, template_dir):
            dataset_versions.versioning(ds, template_dir).validate(version)
    else:
        product_versions.validate_version(subject, version)

"""Valid values for the launch requests' fields, for forms and pickers.

Products go by a different name at each stage: a build takes the product's directory
(`template`), publishing its store name from the recipe (`db-template`), and distribution its
product-metadata name (`template_db`). Each has its own lister."""

from pathlib import Path

import yaml

from dcpy.configuration import INGEST_DEF_DIR, PRODUCTS_DIR
from dcpy.lifecycle import product_metadata
from dcpy.lifecycle.ingest.plan import get_jinja_vars
from dcpy.product_metadata.models.metadata.org import OrgMetadata

RECIPE_FILE = "recipe.yml"


def _recipes(products_dir: Path) -> dict[str, Path]:
    if not products_dir.is_dir():
        raise FileNotFoundError(f"Products directory not found: {products_dir}")
    return {p.parent.name: p for p in sorted(products_dir.glob(f"*/{RECIPE_FILE}"))}


def build_products(products_dir: Path = PRODUCTS_DIR) -> list[str]:
    """Products a build can take: directories under products/ with a recipe.yml."""
    return list(_recipes(products_dir))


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


def publishing_products(products_dir: Path = PRODUCTS_DIR) -> list[str]:
    """Products publish can take: each recipe's `product`, its name in the publishing store."""
    names = set()
    for path in _recipes(products_dir).values():
        product = (yaml.safe_load(path.read_text()) or {}).get("product")
        if product:
            names.add(product)
    return sorted(names)


def metadata_products(org_md: OrgMetadata | None = None) -> list[str]:
    """Products distribute can take: those listed in product metadata."""
    org_md = org_md or product_metadata.load()
    return sorted(org_md.metadata.products)


def destinations(product: str, org_md: OrgMetadata | None = None) -> list[str]:
    """Destination ids across a metadata product's datasets."""
    org_md = org_md or product_metadata.load()
    paths = org_md.query_product_dataset_destinations(product_ids={product})
    return sorted({p.split(".")[2] for p in paths})


def datasets(product: str, org_md: OrgMetadata | None = None) -> list[str]:
    """Dataset ids of a metadata product."""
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

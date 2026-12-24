"""Product identity: one name per product, and what it resolves to at each stage.

A product's name is its folder under products/ (`pluto`, `template`). The same name is its
product-metadata product (`product-metadata/products/<name>/`) and its prefix in the
publishing store (`pluto/26v1/published/...`, `builds/pluto/<build id>/...`), and a recipe's
`product:` is that name too. Products with metadata and no folder (built elsewhere, only
distributed) go by their metadata name. A product made elsewhere that we collect and publish
(e.g. MIH areas, drawn by GIS) has a folder with a recipe that says `collect: true`, and nothing
else: it's buildable, and its build collects (dcpy.lifecycle.builds.collect).

The exceptions are listed here, and only here."""

from collections.abc import Iterable
from dataclasses import dataclass
from pathlib import Path

import yaml

from dcpy.configuration import PRODUCTS_DIR

RECIPE_FILE = "recipe.yml"

# Publishing names that differ from the product's name. None today: ceqr published as db-ceqr
# on DigitalOcean, and is `ceqr` here (DIGITALOCEAN_PRODUCT_PREFIXES maps the copy).
# ceqr_app/schools_recipe.yml publishes as ceqr-app-data (its own layout, outside lifecycle).
_PUBLISHING_NAMES: dict[str, str] = {}


@dataclass(frozen=True)
class Product:
    name: str
    folder: Path | None = None
    has_metadata: bool = False

    @property
    def path(self) -> Path:
        """The product's folder under products/."""
        if self.folder is None:
            raise ValueError(f"Product '{self.name}' has no folder under products/")
        return self.folder

    @property
    def recipe_path(self) -> Path:
        return self.path / RECIPE_FILE

    @property
    def buildable(self) -> bool:
        """Whether a build can take it: its folder has a recipe.yml."""
        return self.folder is not None and (self.folder / RECIPE_FILE).is_file()

    @property
    def collected(self) -> bool:
        """Whether it's made elsewhere: its recipe says `collect: true`, so its build collects
        the files handed over and publishes them, with no draft."""
        return self.buildable and is_collected(self.recipe_path)

    @property
    def publishing_name(self) -> str:
        return publishing_name(self.name)

    @property
    def metadata_name(self) -> str | None:
        return self.name if self.has_metadata else None


def is_collected(recipe_path: Path) -> bool:
    """Whether a recipe says `collect: true`. Read as plain YAML, without the recipe model: a
    collected recipe has nothing to template."""
    recipe = yaml.safe_load(recipe_path.read_text()) or {}
    return recipe.get("collect") is True


def recipe_package_datasets(recipe_path: Path) -> list[str]:
    """The datasets(-variants) a recipe's `package` section packages in the build, sorted;
    none without one. Read as plain YAML, like is_collected: only the entries' `dataset`."""
    recipe = yaml.safe_load(recipe_path.read_text()) or {}
    files = (recipe.get("package") or {}).get("files") or []
    found: set[str] = set()
    for entry in files:
        dataset = entry.get("dataset") if isinstance(entry, dict) else None
        found.update([dataset] if isinstance(dataset, str) else dataset or [])
    return sorted(found)


def package_datasets(product: str, products_dir: Path | None = None) -> list[str]:
    """The datasets `product`'s build packages, from its recipe's `package` section: their
    packages are published with each version. Empty for a product without a recipe or a
    package section, whose packages (if any) are made from BYTES after publish."""
    recipe = (products_dir or PRODUCTS_DIR) / product_name(product) / RECIPE_FILE
    return recipe_package_datasets(recipe) if recipe.is_file() else []


def publishing_name(product: str) -> str:
    """A product's prefix in the publishing store. A publishing name passes through."""
    return _PUBLISHING_NAMES.get(product, product)


def product_name(name: str) -> str:
    """The product a publishing name is for. A product name passes through."""
    return {v: k for k, v in _PUBLISHING_NAMES.items()}.get(name, name)


def _metadata_names() -> list[str]:
    from dcpy.lifecycle import product_metadata

    return list(product_metadata.load().metadata.products)


def _folders(products_dir: Path) -> dict[str, Path]:
    if not products_dir.is_dir():
        raise FileNotFoundError(f"Products directory not found: {products_dir}")
    return {
        p.name: p
        for p in sorted(products_dir.iterdir())
        if p.is_dir() and not p.name.startswith((".", "_"))
    }


def list_products(
    products_dir: Path = PRODUCTS_DIR,
    metadata_names: Iterable[str] | None = None,
) -> list[Product]:
    """Every product: folders under products/ with a recipe or product metadata, and
    metadata products without a folder. `metadata_names` defaults to the product metadata's."""
    metadata = set(_metadata_names() if metadata_names is None else metadata_names)
    folders = {
        name: path
        for name, path in _folders(products_dir).items()
        if name in metadata or any(path.glob("recipe*.yml"))
    }
    return [
        Product(name=name, folder=folders.get(name), has_metadata=name in metadata)
        for name in sorted(set(folders) | metadata)
    ]


def get(
    name: str,
    products_dir: Path = PRODUCTS_DIR,
    metadata_names: Iterable[str] | None = None,
) -> Product:
    for product in list_products(products_dir, metadata_names):
        if product.name == name:
            return product
    raise ValueError(f"Unknown product '{name}'")


def buildable(products_dir: Path = PRODUCTS_DIR) -> list[Product]:
    """Products a build can take. Doesn't read product metadata."""
    return [
        Product(name=name, folder=path)
        for name, path in _folders(products_dir).items()
        if (path / RECIPE_FILE).is_file()
    ]


def collected(products_dir: Path = PRODUCTS_DIR) -> list[Product]:
    """Buildable products made elsewhere, whose builds collect (Product.collected)."""
    return [p for p in buildable(products_dir) if p.collected]

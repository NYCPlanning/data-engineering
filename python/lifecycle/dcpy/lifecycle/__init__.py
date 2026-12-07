"""Lifecycle module for data engineering operations."""

from dcpy.configuration import PRODUCTS_DIR
from dcpy.lifecycle.products import Product, buildable


def list_products() -> list[Product]:
    """Products a build can take: folders under products/ with a recipe.yml.

    Raises:
        FileNotFoundError: If the products directory doesn't exist
    """
    return buildable(PRODUCTS_DIR)


__all__ = ["list_products"]

from pathlib import Path

import pytest
import yaml

from dcpy.configuration import PRODUCTS_DIR
from dcpy.lifecycle import products
from dcpy.lifecycle.stores.connectors import _map_product_name


@pytest.fixture
def products_dir(tmp_path: Path) -> Path:
    (tmp_path / "pluto").mkdir()
    (tmp_path / "pluto" / "recipe.yml").write_text("product: pluto\n")
    (tmp_path / "factfinder" / "qa").mkdir(parents=True)
    (tmp_path / "factfinder" / "recipe_qa.yml").write_text("product: factfinder\n")
    (tmp_path / "zap").mkdir()  # metadata only
    (tmp_path / "notes").mkdir()  # neither
    (tmp_path / "__pycache__").mkdir()
    return tmp_path


def test_list_products(products_dir):
    listed = products.list_products(products_dir, ["pluto", "zap", "dcm"])
    assert [p.name for p in listed] == ["dcm", "factfinder", "pluto", "zap"]
    by_name = {p.name: p for p in listed}
    assert by_name["pluto"].buildable
    assert by_name["pluto"].metadata_name == "pluto"
    assert by_name["pluto"].publishing_name == "pluto"
    assert not by_name["factfinder"].buildable
    assert by_name["factfinder"].metadata_name is None
    assert by_name["zap"].folder == products_dir / "zap"
    assert by_name["dcm"].folder is None
    with pytest.raises(ValueError, match="no folder"):
        by_name["dcm"].recipe_path


def test_get(products_dir):
    assert products.get("pluto", products_dir, []).folder == products_dir / "pluto"
    with pytest.raises(ValueError, match="Unknown product"):
        products.get("db-pluto", products_dir, [])


def test_buildable(products_dir):
    assert [p.name for p in products.buildable(products_dir)] == ["pluto"]


def test_publishing_name():
    assert products.publishing_name("pluto") == "pluto"
    # ceqr was db-ceqr on DigitalOcean; nothing here has a db-* name.
    assert products.publishing_name("ceqr") == "ceqr"
    assert _map_product_name("ceqr") == "ceqr"
    assert products.product_name("ceqr") == "ceqr"


@pytest.mark.skipif(not PRODUCTS_DIR.is_dir(), reason="needs the repo's products/")
def test_repo_recipes_use_the_product_name():
    """A recipe's `product:` is its folder's publishing name (ceqr_app's isn't lifecycle's)."""
    for recipe in PRODUCTS_DIR.glob("*/**/recipe*.yml"):
        if recipe.name.endswith(".lock.yml") or "ceqr_app" in recipe.parts:
            continue
        folder = recipe.relative_to(PRODUCTS_DIR).parts[0]
        product = (yaml.safe_load(recipe.read_text()) or {}).get("product")
        assert product == products.publishing_name(folder), recipe

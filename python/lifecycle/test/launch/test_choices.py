from pathlib import Path

import pytest

from dcpy.lifecycle.launch import choices
from test.resources.package_and_distribute import org_md


@pytest.fixture
def products_dir(tmp_path: Path) -> Path:
    for name in ["template", "pluto"]:
        (tmp_path / name).mkdir()
        (tmp_path / name / "recipe.yml").write_text(f"product: {name}\n")
    (tmp_path / "pluto" / "recipe-minor.yml").write_text("product: pluto\n")
    (tmp_path / "pluto" / "recipe.lock.yml").write_text("product: pluto\n")
    (tmp_path / "colp").mkdir()  # metadata, no recipe
    (tmp_path / "not_a_product").mkdir()
    return tmp_path


@pytest.fixture
def template_dir(tmp_path: Path) -> Path:
    d = tmp_path / "templates"
    d.mkdir()
    (d / "versioned.yml").write_text(
        "id: versioned\nsource: {key: 'x_{{ version }}'}\n"
    )
    (d / "unversioned.yml").write_text("id: unversioned\n")
    return d


def test_products(products_dir):
    assert choices.products(products_dir, org_md) == ["colp", "pluto", "template"]
    assert choices.recipe_files("pluto", products_dir) == ["recipe", "recipe-minor"]


def test_product_folders_leave_out_metadata_only_products(products_dir):
    (products_dir / "colp").rmdir()  # colp: product metadata, no folder
    assert choices.products(products_dir, org_md) == ["colp", "pluto", "template"]
    assert choices.product_folders(products_dir, org_md) == ["pluto", "template"]


def test_products_dir_missing(tmp_path):
    with pytest.raises(FileNotFoundError, match="Products directory not found"):
        choices.products(tmp_path / "nope", org_md)


def test_templates(template_dir):
    assert choices.ingest_templates(template_dir) == ["unversioned", "versioned"]
    assert choices.template_takes_version("versioned", template_dir)
    assert not choices.template_takes_version("unversioned", template_dir)
    assert choices.templates_taking_version(template_dir) == ["versioned"]


def test_datasets_and_destinations():
    assert choices.datasets("colp", org_md)
    assert choices.destinations("colp", org_md)

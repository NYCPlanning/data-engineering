from pathlib import Path

import pytest

from dcpy.lifecycle.launch import choices
from test.resources.package_and_distribute import org_md


@pytest.fixture
def products_dir(tmp_path: Path) -> Path:
    for name, product in [("template", "db-template"), ("pluto", "db-pluto")]:
        (tmp_path / name).mkdir()
        (tmp_path / name / "recipe.yml").write_text(f"product: {product}\n")
    (tmp_path / "pluto" / "recipe-minor.yml").write_text("product: db-pluto\n")
    (tmp_path / "pluto" / "recipe.lock.yml").write_text("product: db-pluto\n")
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
    assert choices.build_products(products_dir) == ["pluto", "template"]
    assert choices.publishing_products(products_dir) == ["db-pluto", "db-template"]
    assert choices.recipe_files("pluto", products_dir) == ["recipe", "recipe-minor"]


def test_products_dir_missing(tmp_path):
    with pytest.raises(FileNotFoundError, match="Products directory not found"):
        choices.build_products(tmp_path / "nope")


def test_templates(template_dir):
    assert choices.ingest_templates(template_dir) == ["unversioned", "versioned"]
    assert choices.template_takes_version("versioned", template_dir)
    assert not choices.template_takes_version("unversioned", template_dir)
    assert choices.templates_taking_version(template_dir) == ["versioned"]


def test_metadata_products_and_destinations():
    assert choices.metadata_products(org_md) == ["colp"]
    assert choices.datasets("colp", org_md)
    assert choices.destinations("colp", org_md)

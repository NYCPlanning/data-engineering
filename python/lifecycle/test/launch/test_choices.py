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


_SOURCE = """
  source: {type: local_file, path: x.csv}
  file_format: {type: csv}"""


def test_template_modes(template_dir):
    (template_dir / "moded.yml").write_text(
        "id: moded\nattributes: {name: Moded}\ningestion:"
        + _SOURCE
        + """
  processing_steps:
  - name: append_prev
    mode: append
  - name: clean_column_names
  - name: upsert_column_of_previous_version
    mode: update_column
  - name: append_prev
    mode: append
"""
    )
    (template_dir / "plain.yml").write_text(
        "id: plain\nattributes: {name: Plain}\ningestion:"
        + _SOURCE
        + "\n  processing_steps:\n  - name: clean_column_names\n"
    )
    assert choices.template_modes("moded", template_dir) == ["append", "update_column"]
    assert choices.template_modes("plain", template_dir) == []


def test_template_modes_of_a_data_source(template_dir):
    (template_dir / "multi.yml").write_text(
        """id: multi
attributes: {name: Multi}
source: {type: local_file, path: x.gdb}
dataset_defaults:
  processing_steps: [{name: append_prev, mode: append}]
datasets:
- id: a
  attributes: {name: A}
  file_format: {type: geodatabase, layer: a}
  processing_steps: [{name: upsert_column_of_previous_version, mode: update_column}]
- id: b
  attributes: {name: B}
  file_format: {type: geodatabase, layer: b}
"""
    )
    assert choices.template_modes("multi", template_dir) == ["append", "update_column"]


def test_template_modes_of_the_repo_templates():
    # Only the 2010 ACS population templates declare modes today.
    repo_templates = Path(__file__).parents[4] / "ingest_templates"
    assert choices.template_modes("dcp_pop_acs2010_housing", repo_templates) == [
        "append",
        "update_column",
    ]


def test_datasets_and_destinations():
    assert choices.datasets("colp", org_md)
    assert choices.destinations("colp", org_md)

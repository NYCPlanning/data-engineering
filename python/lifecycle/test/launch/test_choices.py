from pathlib import Path
from types import SimpleNamespace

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


def test_destination_types():
    assert choices.destination_types("colp", org_md) == ["bytes", "sftp", "socrata"]


def test_destination_tags():
    # The test metadata has no destination tags, so a product shaped like OrgMetadata's.
    def dest(type, tags):
        return SimpleNamespace(type=type, tags=tags)

    destinations = {
        "a": [dest("open_data", ["25c", "socrata_unpublished"]), dest("bytes", [])],
        "b": [dest("open_data", ["socrata_unpublished"])],
    }
    md = SimpleNamespace(
        product=lambda product: SimpleNamespace(
            metadata=SimpleNamespace(datasets=list(destinations)),
            dataset=lambda ds: SimpleNamespace(destinations=destinations[ds]),
        )
    )
    assert choices.destination_tags("cscl", md) == ["25c", "socrata_unpublished"]
    assert choices.destination_types("cscl", md) == ["bytes", "open_data"]
    assert choices.destination_tags("colp", org_md) == []


def test_distribute_destinations():
    def dests(**request):
        return choices.distribute_destinations("colp", org_md=org_md, **request)

    every = [
        "colp.colp.bytes",
        "colp.colp.garlic_sftp",
        "colp.colp.socrata_prod",
        "colp.colp.socrata_unparsed",
    ]
    assert dests() == every
    assert dests(destination_types=["socrata"]) == [
        "colp.colp.socrata_prod",
        "colp.colp.socrata_unparsed",
    ]
    assert dests(destination_ids=["bytes", "socrata_prod"]) == [
        "colp.colp.bytes",
        "colp.colp.socrata_prod",
    ]
    assert dests(destination_ids=["bytes"], destination_types=["socrata"]) == []
    assert dests(datasets=["colp"]) == every
    assert dests(datasets=["not_a_dataset"]) == []
    assert dests(destination_tags=["nope"]) == []


def test_published_versions_newest_first(monkeypatch):
    from dcpy.lifecycle.builds.artifacts import listing

    monkeypatch.setattr(
        listing, "list_published", lambda product: ["25v1", "26v1", "25v2", "odd"]
    )
    assert choices.published_versions("pluto") == ["26v1", "25v2", "25v1", "odd"]

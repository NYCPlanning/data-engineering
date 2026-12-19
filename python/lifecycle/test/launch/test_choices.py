from datetime import date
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


TODAY = date(2026, 12, 9)


@pytest.fixture
def grid_templates(tmp_path: Path) -> Path:
    d = tmp_path / "grid_templates"
    d.mkdir()
    (d / "enrollment.yml").write_text(
        "id: enrollment\nversion_scheme: school_year\n"
        "source: {key: 'x_{{ version }}'}\n"
    )
    (d / "pair.yml").write_text(
        "version_scheme: school_year\ndatasets:\n- id: pair_a\n- id: pair_b\n"
    )
    (d / "plain.yml").write_text("id: plain\nsource: {key: 'x_{{ version }}'}\n")
    return d


def _grid(template, template_dir, archived: dict[str, list[str]]):
    return choices.ingest_grid_versions(
        template,
        template_dir=template_dir,
        archived=lambda ds: archived.get(ds, []),
        today=TODAY,
    )


def test_ingest_grid_versions(grid_templates):
    g = _grid("enrollment", grid_templates, {"enrollment": ["2022-23", "2024-25"]})
    assert g is not None
    # from the first archived through today's (2026-27), plus one ahead, newest first
    assert g.versions == [
        "2027-28",
        "2026-27",
        "2025-26",
        "2024-25",
        "2023-24",
        "2022-23",
    ]
    assert g.archived == {"2022-23", "2024-25"}
    assert g.default == "2026-27"  # the newest missing one that's started


def test_ingest_grid_default_runs_ahead_then_newest(grid_templates):
    archived = ["2024-25", "2025-26", "2026-27"]
    g = _grid("enrollment", grid_templates, {"enrollment": archived})
    assert g is not None and g.default == "2027-28"  # everything started is archived

    g = _grid("enrollment", grid_templates, {"enrollment": [*archived, "2027-28"]})
    assert g is not None and g.default == "2027-28"  # all archived: the newest


def test_ingest_grid_versions_of_a_multi_dataset_template(grid_templates):
    g = _grid(
        "pair",
        grid_templates,
        {"pair_a": ["2025-26", "2026-27"], "pair_b": ["2025-26"]},
    )
    assert g is not None
    assert g.versions == ["2027-28", "2026-27", "2025-26"]
    assert g.archived == {"2025-26"}  # only what both have
    assert g.default == "2026-27"


def test_no_ingest_grid(grid_templates):
    # no version_scheme
    assert _grid("plain", grid_templates, {"plain": ["2025-26"]}) is None
    # nothing archived in the scheme
    assert _grid("enrollment", grid_templates, {"enrollment": ["odd"]}) is None
    assert _grid("enrollment", grid_templates, {}) is None


def _org_md(current_versions: dict[str, str | None]):
    """Just enough of OrgMetadata for product_current_version: products with a
    dataset_defaults.current_version."""

    def product(name):
        defaults = SimpleNamespace(current_version=current_versions[name])
        return SimpleNamespace(metadata=SimpleNamespace(dataset_defaults=defaults))

    return SimpleNamespace(
        metadata=SimpleNamespace(products=list(current_versions)), product=product
    )


@pytest.mark.parametrize(
    ("product", "expected"),
    [
        ("pluto", "26v3"),
        ("unset", None),
        ("blank_snippet", None),  # an empty strings.yml entry renders as "None"
        ("not_listed", None),
    ],
)
def test_product_current_version(product, expected):
    from dcpy.lifecycle import product_metadata

    org = _org_md({"pluto": "26v3", "unset": None, "blank_snippet": "None"})
    assert product_metadata.product_current_version(product, org) == expected


def test_current_version_only_in_the_scheme(monkeypatch):
    from dcpy.lifecycle import product_metadata

    current = {"pluto": "26v3.0.1", "cpdb": "latest", "colp": "202610"}
    monkeypatch.setattr(
        product_metadata,
        "product_current_version",
        lambda product, org_md=None: current.get(product),
    )
    assert choices.current_version("pluto") == "26v3.0.1"  # a patch is in the scheme
    assert choices.current_version("cpdb") is None  # not a capital_budget version
    assert choices.current_version("colp") == "202610"  # no scheme declared: any
    assert choices.current_version("nothing") is None


def _product_grid(published: list[str], product="pluto"):
    return choices.product_grid_versions(
        product, published=lambda p: published, today=TODAY
    )


def test_product_grid_versions():
    g = _product_grid(["26v3", "26v3.1", "26v4"])
    assert g is not None
    # from the first published through today's (26v4.2: December), plus one ahead
    assert g.versions == [
        "27v1",
        "26v4.2",
        "26v4.1",
        "26v4",
        "26v3.2",
        "26v3.1",
        "26v3",
    ]
    assert g.archived == {"26v3", "26v3.1", "26v4"}
    assert g.done_label == "published"
    assert g.default == "26v4.1"  # the next after the newest published


def test_product_grid_default_after_a_published_patch():
    g = _product_grid(["26v4", "26v4.0.1"])
    assert g is not None
    assert g.default == "26v4.1"
    assert _product_grid(["26v4", "26v4.1", "26v4.2", "27v1"]).default == "27v1.1"


def test_product_grid_default_with_older_gaps():
    # an unpublished version behind the newest published one isn't the next to build
    g = _product_grid(["26v3", "26v4"])
    assert g is not None and "26v3.1" in g.versions
    assert g.default == "26v4.1"


def test_no_product_grid():
    assert _product_grid([]) is None  # nothing published
    assert _product_grid(["latest"]) is None  # nothing published in the scheme
    assert _product_grid(["202610"], product="colp") is None  # no scheme declared


def test_validate_version(grid_templates):
    choices.validate_version("build", "pluto", "26v2.1.1")  # a patch
    with pytest.raises(ValueError, match="major_minor"):
        choices.validate_version("collect", "pluto", "2026")
    choices.validate_version("build", "colp", "anything")  # no scheme declared

    choices.validate_version("ingest", "enrollment", "2025-26", grid_templates)
    with pytest.raises(ValueError):
        choices.validate_version("ingest", "enrollment", "26", grid_templates)
    with pytest.raises(ValueError):  # every dataset's scheme
        choices.validate_version("ingest", "pair", "26", grid_templates)
    choices.validate_version("ingest", "plain", "26", grid_templates)

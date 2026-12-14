from pathlib import Path

import pandas as pd
import pytest

from dcpy.connectors import ingest_datastore
from dcpy.connectors.hybrid_pathed_storage import PathedStorageConnector, StorageType
from dcpy.lifecycle import connector_registry
from dcpy.lifecycle.ingest import dependencies, run
from dcpy.lifecycle.ingest.connectors import get_processed_datastore_connector
from dcpy.lifecycle.ingest.dependencies import DependencyError, Template

from .shared import TEST_DATA_DIR

REPO = Path(__file__).resolve().parents[4]
REPO_TEMPLATES = REPO / "ingest_templates"
# The local stack's test templates, linked in beside production's (apps/stack/docker-compose.yml).
STACK_TEMPLATES = REPO / "apps" / "stack" / "ingest_templates"


def t(
    id: str,
    *depends_on: str,
    scheme: str | None = None,
    datasets=None,
    source: tuple[str, str] | None = None,
):
    """A template; a child's source reads its first parent unless given."""
    source_type, source_key = source or (
        ("edm.recipes.datasets", depends_on[0]) if depends_on else ("local_file", "x")
    )
    return Template(
        id=id,
        datasets=tuple(datasets or [id]),
        depends_on=tuple(depends_on),
        version_scheme=scheme,
        source_type=source_type,
        source_key=source_key,
    )


def graph(*templates: Template) -> dependencies.IngestDependencies:
    return dependencies.build({x.id: x for x in templates})


def test_every_ingest_template_has_valid_dependencies():
    """CI's check: an unknown parent, a cycle or mixed version schemes in ingest_templates/
    fails here."""
    deps = dependencies.check(REPO_TEMPLATES)
    assert "doi_evictions_geocoded" in deps.dependents()


def test_the_stack_templates_have_valid_dependencies_beside_production(tmp_path):
    """The stack's TEMPLATE_DIR: both directories, no id in both."""
    stack = {p.name for p in STACK_TEMPLATES.glob("*.yml")}
    assert stack and not stack & {p.name for p in REPO_TEMPLATES.glob("*.yml")}
    for path in [*REPO_TEMPLATES.glob("*.yml"), *STACK_TEMPLATES.glob("*.yml")]:
        (tmp_path / path.name).symlink_to(path)
    deps = dependencies.check(tmp_path)
    assert "bpl_libraries_inbox_test_child" in deps.dependents()


def test_graph_parents_children_and_order():
    deps = graph(
        t("supplemented", "validation"),
        t("validation", "libraries"),
        t("libraries"),
        t("unrelated"),
    )
    assert deps.errors == {}
    assert deps.parents("validation") == ["libraries"]
    assert deps.parents("libraries") == []
    assert deps.children("libraries") == ["validation"]
    assert deps.dependents() == ["validation", "supplemented"]
    assert deps.order.index("libraries") < deps.order.index("validation")
    assert deps.order.index("validation") < deps.order.index("supplemented")
    # one grid of versions for the family, the root's
    assert {deps.family(d) for d in ["libraries", "validation", "supplemented"]} == {
        "libraries"
    }
    assert deps.family("unrelated") == "unrelated"


def test_a_child_of_a_multi_dataset_template_and_parents_by_dataset():
    deps = graph(
        t("source", datasets=["layer_a", "layer_b"]),
        t("child", "layer_a", "layer_b"),
    )
    assert deps.errors == {}
    assert deps.parents("child") == ["layer_a", "layer_b"]
    assert deps.family("child") == "layer_a"


def test_two_roots_share_one_family():
    deps = graph(t("b"), t("a"), t("child", "b", "a"))
    assert {deps.family(d) for d in ["a", "b", "child"]} == {"a"}


def test_unknown_parent():
    deps = graph(t("child", "nope"), t("grandchild", "child"), t("ok"))
    assert "nope" in deps.errors["child"]
    assert "child" in deps.errors["grandchild"]
    assert deps.parents("child") == []
    assert deps.dependents() == []
    assert deps.family("child") == "child"


@pytest.mark.parametrize(
    "templates",
    [
        [t("a", "b"), t("b", "a")],
        [t("a", "a")],
        [t("a", "c"), t("b", "a"), t("c", "b")],
    ],
)
def test_cycle(templates):
    deps = graph(*templates, t("below", "a"), t("fine"))
    for x in templates:
        assert "cycle" in deps.errors[x.id]
    assert "below" in deps.errors
    assert "fine" not in deps.errors
    assert deps.order == ["fine"]


def test_parents_with_mixed_schemes():
    deps = graph(
        t("a", scheme="school_year"),
        t("b"),
        t("child", "a", "b"),
        t("grandchild", "child"),
    )
    assert "schemes differ" in deps.errors["child"]
    assert "grandchild" in deps.errors
    assert deps.dependents() == []


def test_child_declaring_another_scheme():
    deps = graph(t("a", scheme="school_year"), t("child", "a", scheme="date"))
    assert "school_year" in deps.errors["child"]


def test_child_inherits_and_may_restate_its_parents_scheme():
    deps = graph(
        t("a", scheme="school_year"),
        t("b", "a", scheme="school_year"),
        t("c", "b"),
    )
    assert deps.errors == {}
    assert deps.scheme("c") == "school_year"


def test_check_raises_with_every_reason(tmp_path):
    (tmp_path / "a.yml").write_text("id: a\ndepends_on: [b]\n")
    (tmp_path / "c.yml").write_text(
        "id: c\ndepends_on: [c]\nsource: {type: edm.recipes.datasets, key: c}\n"
    )
    with pytest.raises(DependencyError, match=r"(?s)- a: .*b.*- c: .*cycle"):
        dependencies.check(tmp_path)


def test_load_reads_templates(tmp_path):
    (tmp_path / "parent.yml").write_text("id: parent\nversion_scheme: school_year\n")
    (tmp_path / "child.yml").write_text(
        "id: child\ndepends_on:\n  - parent\n"
        "ingestion:\n  source:\n    type: edm.recipes.datasets\n    key: parent\n"
    )
    deps = dependencies.load(tmp_path)
    assert deps.parents("child") == ["parent"]
    assert deps.scheme("child") == "school_year"


def test_ready_when_every_parent_has_the_version():
    deps = graph(t("a"), t("b"), t("child", "a", "b"))
    assert not deps.is_ready("child", "v1", {"a": ["v1"]})
    assert not deps.is_ready("child", "v1", {"a": ["v1"], "b": ["v2"]})
    assert deps.is_ready("child", "v1", {"a": ["v1", "v2"], "b": ["v1"]})
    assert not deps.is_ready("a", "v1", {"a": ["v1"]})  # no parents


def test_child_ingested_at_a_version_reads_the_parent_at_that_version(tmp_path):
    """The child's edm.recipes.datasets source pulls the parent's archive at the version the
    child is ingested at."""
    defs = tmp_path / "definitions"
    defs.mkdir()
    for version in ["v1", "v2"]:
        (defs / "parent.yml").write_text(
            "id: parent\nattributes: {name: parent}\n"
            "ingestion:\n  source:\n    type: local_file\n"
            f"    key: {TEST_DATA_DIR / ('test.csv' if version == 'v1' else 'test2.csv')}\n"
            "  file_format: {type: csv}\n"
        )
        run.ingest(
            "parent",
            version,
            push=True,
            staging_dir=tmp_path / f"staging_{version}",
            definition_dir=defs,
        )
    (defs / "child.yml").write_text(
        "id: child\ndepends_on: [parent]\nattributes: {name: child}\n"
        "ingestion:\n  source:\n    type: edm.recipes.datasets\n    key: parent\n"
        "  file_format: {type: parquet}\n"
    )
    assert dependencies.check(defs).parents("child") == ["parent"]

    result = run.ingest(
        "child", "v1", push=True, staging_dir=tmp_path / "child", definition_dir=defs
    )

    assert [(a.key, a.version) for a in result.archived] == [("child", "v1")]
    root = get_processed_datastore_connector().storage.storage.root_path
    child = pd.read_parquet(root / "child" / "v1" / "child.parquet")
    parent_v1 = pd.read_parquet(root / "parent" / "v1" / "parent.parquet")
    parent_v2 = pd.read_parquet(root / "parent" / "v2" / "parent.parquet")
    assert child.equals(parent_v1)
    assert not child.equals(parent_v2)


def test_a_parent_named_by_template_is_all_its_datasets():
    deps = graph(
        t("source", datasets=["layer_a", "layer_b"]),
        t("child", "source", source=("edm.recipes.datasets", "layer_a")),
    )
    assert deps.errors == {}
    assert deps.parents("child") == ["layer_a", "layer_b"]


@pytest.mark.parametrize(
    "source",
    [
        ("edm.recipes.datasets", "unrelated"),  # not a parent
        ("api", "a"),  # not a read of the archive
    ],
)
def test_child_source_must_read_a_parent(source):
    deps = graph(t("a"), t("unrelated"), t("child", "a", source=source))
    assert "must be a edm.recipes.datasets read" in deps.errors["child"]
    assert deps.dependents() == []


def test_child_source_may_read_any_of_its_parents():
    deps = graph(
        t("a"), t("b"), t("child", "a", "b", source=("edm.recipes.datasets", "b"))
    )
    assert deps.errors == {}


def test_load_reads_a_multi_dataset_templates_source(tmp_path):
    (tmp_path / "parent.yml").write_text("id: parent\n")
    (tmp_path / "child.yml").write_text(
        "id: child\ndepends_on: [parent]\n"
        "source: {type: edm.recipes.datasets, key: parent}\n"
        "datasets: [{id: layer}]\n"
    )
    deps = dependencies.load(tmp_path)
    assert deps.errors == {}
    assert deps.parents("child") == ["parent"]


def test_child_reads_its_parent_from_the_store_ingest_archives_to(
    tmp_path, monkeypatch
):
    """The child names edm.recipes.datasets, but ingest archives elsewhere
    (DCPY_INGEST_DATASETS_CONNECTOR): it reads the parent from there."""
    store = ingest_datastore.Connector(
        storage=PathedStorageConnector.from_storage_kwargs(
            conn_type="ingest_storage",
            storage_backend=StorageType.LOCAL,
            local_dir=tmp_path / "elsewhere",
            _mkdir=True,
        )
    )
    connector_registry.connectors.register(store, conn_type="test.elsewhere")
    monkeypatch.setenv("DCPY_INGEST_DATASETS_CONNECTOR", "test.elsewhere")
    defs = tmp_path / "definitions"
    defs.mkdir()
    (defs / "parent.yml").write_text(
        "id: parent\nattributes: {name: parent}\n"
        "ingestion:\n  source:\n    type: local_file\n"
        f"    key: {TEST_DATA_DIR / 'test.csv'}\n"
        "  file_format: {type: csv}\n"
    )
    (defs / "child.yml").write_text(
        "id: child\ndepends_on: [parent]\nattributes: {name: child}\n"
        "ingestion:\n  source:\n    type: edm.recipes.datasets\n    key: parent\n"
        "  file_format: {type: parquet}\n"
    )
    for template in ("parent", "child"):
        run.ingest(
            template,
            "v1",
            push=True,
            staging_dir=tmp_path / template,
            definition_dir=defs,
        )

    root = tmp_path / "elsewhere"
    assert not (
        connector_registry.connectors["edm.recipes.datasets"].storage.storage.root_path
        / "parent"
    ).exists()
    assert pd.read_parquet(root / "child" / "v1" / "child.parquet").equals(
        pd.read_parquet(root / "parent" / "v1" / "parent.parquet")
    )

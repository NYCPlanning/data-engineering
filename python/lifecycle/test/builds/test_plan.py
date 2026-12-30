import os
import tempfile
from datetime import date, datetime
from pathlib import Path
from unittest import TestCase
from unittest.mock import MagicMock, Mock

import pandas as pd
import pytest

from dcpy.connectors import ingest_datastore
from dcpy.connectors.ingest_datastore import DatasetType
from dcpy.connectors.registry import ConnectorRegistry
from dcpy.lifecycle import connector_registry, product_versions, versions
from dcpy.lifecycle.builds import plan
from dcpy.lifecycle.builds.models import BuildExports, InputDataset, StageConfigValue
from dcpy.lifecycle.stores.models import BuildKey, PublishKey

from .conftest import (
    REQUIRED_VERSION_ENV_VAR,
    RESOURCES_DIR,
    set_mock_published_connector,
)

RECIPE_PATH = RESOURCES_DIR / "recipe.yml"
RECIPE_NO_DEFAULTS_PATH = RESOURCES_DIR / "recipe_no_defaults.yml"
RECIPE_NO_VERSION_PATH = RESOURCES_DIR / "recipe_no_version.yml"
RECIPE_W_VERSION_TYPE = RESOURCES_DIR / "recipe_w_version_type.yml"
RECIPE_W_MULTIPLE_SOURCES = RESOURCES_DIR / "recipe_edm_custom.yml"
RECIPE_W_STAGES = RESOURCES_DIR / "recipe_w_stages.yml"
RECIPE_W_UNRESOLVABLE_STAGES = RESOURCES_DIR / "recipe_w_unresolvable_var.yml"
BUILD_METADATA_PATH = RESOURCES_DIR / "build_metadata.json"
SOURCE_VERSIONS_PATH = RESOURCES_DIR / "source_data_versions.csv"

PRODUCT = "Tester"
MOCKED_FRESHEST_VERSION = "24v2"
# Listed in no particular order: freshest is picked by version order, not listing order.
MOCKED_VERSIONS = ["24v1", MOCKED_FRESHEST_VERSION, "23v9"]
MOCKED_DATASET_NAME = "Agency Dataset"


@pytest.fixture(autouse=True)
def set_mock_recipes_connector_defaults():
    set_mock_recipes_connector(
        method_responses={
            "list_versions": MOCKED_VERSIONS,
            "get_name": MOCKED_DATASET_NAME,
        }
    )
    # Also mock the published connector to avoid S3 access during VERSION_PREV lookup
    set_mock_published_connector({"list_versions": []})
    # TODO... we should probably at some point figure out a default set of
    # connectors that we can reset to after this fixture yields


def set_mock_recipes_connector(
    method_responses: dict[str, object], conn_type="edm.recipes.datasets"
):
    connector_registry.connectors.clear()

    edm_recipes_mock = MagicMock(spec=ingest_datastore.Connector)
    edm_recipes_mock.conn_type = conn_type
    # An ingest archive with a pg_dump and a csv, archive date and url unknown.
    edm_recipes_mock.get_file_types = Mock(
        return_value={DatasetType.pg_dump, DatasetType.csv}
    )
    edm_recipes_mock.get_archive_date = Mock(return_value=None)
    edm_recipes_mock.get_url = Mock(return_value=None)
    edm_recipes_mock.get_preferred_file_type = Mock(
        side_effect=lambda key, version, preferences: (
            ingest_datastore.Connector.get_preferred_file_type(
                edm_recipes_mock, key, version, preferences
            )
        )
    )
    for method, response in method_responses.items():
        setattr(edm_recipes_mock, method, Mock(return_value=response))
    connector_registry.connectors.register(edm_recipes_mock, conn_type=conn_type)
    assert 1 == len(connector_registry.connectors.list_registered())


def add_required_version_var_to_env():
    os.environ[REQUIRED_VERSION_ENV_VAR] = "v123"


def test_resolve_dataset_fails_without_version():
    ds_id = "test"
    ds = InputDataset(id=ds_id)
    with pytest.raises(Exception, match=f"Dataset '{ds_id}' requires version"):
        ds.dataset


class TestVersionStrategies(TestCase):
    recipe = plan.recipe_from_yaml(RECIPE_PATH)
    recipe.version = None

    def test_no_version_strategy_fails(self):
        self.recipe.version_strategy = None
        with pytest.raises(Exception, match="No version or version_strategy provided"):
            plan.resolve_version(self.recipe)

    def test_today(self):
        self.recipe.version_strategy = versions.SimpleVersionStrategy.today
        assert plan.resolve_version(self.recipe) == versions.generate_today().label

    def test_first_of_month(self):
        self.recipe.version_strategy = versions.SimpleVersionStrategy.first_of_month
        assert (
            plan.resolve_version(self.recipe)
            == versions.generate_first_of_month().label
        )

    def test_simple_bump_latest_release(self):
        set_mock_published_connector({"list_versions": ["23v4", "24v1", "23v5"]})
        self.recipe.version_strategy = (
            versions.SimpleVersionStrategy.bump_latest_release
        )
        assert plan.resolve_version(self.recipe) == "24v2"

    def test_bump_latest_release(self):
        set_mock_published_connector({"list_versions": ["23v4", "24v1", "23v5"]})
        self.recipe.version_strategy = versions.BumpLatestRelease(bump_latest_release=2)
        assert plan.resolve_version(self.recipe) == "24v3"

    def test_pin_to_source_dataset(self):
        version = "20240101"
        set_mock_recipes_connector(
            conn_type="edm.recipes.datasets",
            method_responses={"list_versions": ["20231201", version]},
        )
        self.recipe.version_strategy = versions.PinToSourceDataset(
            pin_to_source_dataset="has_no_version_or_type"
        )
        assert plan.resolve_version(self.recipe) == version

    def test_pin_to_source_dataset_explicit(self):
        source_dataset = "has_pinned_version"
        self.recipe.version_strategy = versions.PinToSourceDataset(
            pin_to_source_dataset=source_dataset
        )
        source_dataset_record = self.recipe.inputs.datasets[1]
        assert source_dataset_record.id == source_dataset, (
            "test setup error - check order of source datasets in recipe.yml"
        )
        assert plan.resolve_version(self.recipe) == source_dataset_record.version

    def test_pin_to_source_dataset_version_env_var(self):
        self.recipe.version_strategy = versions.PinToSourceDataset(
            pin_to_source_dataset="has_version_from_env"
        )
        with pytest.raises(ValueError, match="To use 'pin to source dataset'"):
            plan.resolve_version(self.recipe)

    def test_pin_to_source_dataset_missing_dataset(self):
        dataset = "fake_dataset"
        self.recipe.version_strategy = versions.PinToSourceDataset(
            pin_to_source_dataset=dataset
        )
        with pytest.raises(
            ValueError, match=f"Cannot pin build version to dataset '{dataset}'"
        ):
            plan.resolve_version(self.recipe)


@pytest.mark.usefixtures("file_setup_teardown")
@pytest.mark.usefixtures("create_buckets")
class TestRecipesWithDefaults(TestCase):
    def test_plan_recipe_failing_env_var(self):
        """One of the datasets requires a REQUIRED_VERSION_ENV_VAR environment variable for the version.
        Plan should fail since no variable is present.
        """
        os.environ.pop(REQUIRED_VERSION_ENV_VAR)
        with self.assertRaises(Exception) as e:
            plan.plan(RECIPE_PATH)
            assert REQUIRED_VERSION_ENV_VAR in str(e.exception)

    def test_provide_manual_version(self):
        add_required_version_var_to_env()
        version = "test_version"
        planned = plan.plan_recipe(RECIPE_PATH, version=version)
        assert planned.version == version
        assert planned.is_resolved, "Dataset is not resolved"

    def test_plan_recipe_defaults(self):
        """Tests that defaults are set correctly when a recipe is planned."""
        add_required_version_var_to_env()
        planned = plan.plan_recipe(RECIPE_PATH)

        missing_source = [ds for ds in planned.inputs.datasets if not ds.source]
        assert not missing_source

        had_no_version_or_type = [
            ds for ds in planned.inputs.datasets if ds.id == "has_no_version_or_type"
        ][0]

        assert had_no_version_or_type.version == MOCKED_FRESHEST_VERSION, (
            f"The missing version strategy should be applied to find the freshest version for this dataset. Found {had_no_version_or_type.version}"
        )
        assert had_no_version_or_type.file_type == DatasetType.csv, (
            "The datatype should default to a csv, as specified in the dataset_defaults"
        )
        assert planned.is_resolved, "Dataset is not resolved"

    def test_input_datasets(self):
        add_required_version_var_to_env()
        planned = plan.plan_recipe(RECIPE_PATH)
        datasets = planned.inputs.datasets

        assert datasets[0].id == "has_version_from_env"
        assert datasets[0].source == "edm.recipes.datasets"
        assert datasets[0].name == MOCKED_DATASET_NAME


@pytest.mark.usefixtures("create_buckets")
class TestRecipesWithNoVersion(TestCase):
    def test_no_provided_recipe_fails(self):
        with pytest.raises(Exception, match="No version or version_strategy provided"):
            plan.plan_recipe(RECIPE_NO_VERSION_PATH)

    def test_provide_manual_version(self):
        add_required_version_var_to_env()
        version = "test_version"
        planned = plan.plan_recipe(RECIPE_NO_VERSION_PATH, version=version)
        assert planned.version == version
        assert planned.is_resolved, "Dataset is not resolved"


def test_plan_refuses_a_version_outside_the_products_scheme(monkeypatch):
    monkeypatch.setattr(
        product_versions,
        "versioning",
        lambda product: product_versions.ProductVersioning(product, "major_minor"),
    )
    with pytest.raises(ValueError, match="isn't a major_minor version"):
        plan.plan_recipe(RECIPE_NO_VERSION_PATH, version="20261201")


def test_plan_checks_the_version_a_strategy_produces(monkeypatch):
    monkeypatch.setattr(
        product_versions,
        "versioning",
        lambda product: product_versions.ProductVersioning(product, "major_minor"),
    )
    monkeypatch.setattr(plan, "resolve_version", lambda recipe: "2026-12-01")
    with pytest.raises(ValueError, match="'2026-12-01' isn't a major_minor version"):
        plan.plan_recipe(RECIPE_NO_VERSION_PATH)


def _recipes_connector() -> MagicMock:
    return connector_registry.connectors["edm.recipes.datasets"]  # type: ignore[return-value]


@pytest.mark.usefixtures("file_setup_teardown")
@pytest.mark.usefixtures("create_buckets")
class TestRecipesNoDefaults(TestCase):
    @pytest.fixture(autouse=True)
    def _tmp_path(self, tmp_path):
        self.tmp_path = tmp_path

    def test_plan_recipe_default_type(self):
        """Tests that default type is pg_dump if found when not otherwise specified."""
        add_required_version_var_to_env()
        _recipes_connector().get_file_types.return_value = {
            DatasetType.pg_dump,
            DatasetType.parquet,
        }
        planned = plan.plan_recipe(RECIPE_NO_DEFAULTS_PATH)
        assert planned.inputs.datasets[0].file_type == DatasetType.pg_dump
        assert planned.is_resolved, "Dataset is not resolved"

    def test_serializing_and_deserializing(self):
        """Deserializing python models is a minefield."""
        _recipes_connector().get_file_types.return_value = {
            DatasetType.pg_dump,
            DatasetType.parquet,
        }
        lock_file = plan.plan(
            RECIPE_NO_DEFAULTS_PATH, output_path=self.tmp_path / "recipe.lock.yml"
        )
        plan.recipe_from_yaml(lock_file)

    def test_plan_recipe_populates_archive_date(self):
        _recipes_connector().get_archive_date.return_value = datetime(
            2024, 6, 1, 12, 0, 0
        )
        planned = plan.plan_recipe(RECIPE_NO_DEFAULTS_PATH)
        assert planned.inputs.datasets[0].archive_date == date(2024, 6, 1)

    def test_plan_recipe_populates_url(self):
        _recipes_connector().get_url.return_value = "https://example.com/data"
        planned = plan.plan_recipe(RECIPE_NO_DEFAULTS_PATH)
        assert planned.inputs.datasets[0].url == "https://example.com/data"


@pytest.mark.usefixtures("create_buckets")
class TestRecipeVars(TestCase):
    def test_version_type_var_is_absent(self):
        """Ensures VERSION_TYPE is absent in recipe 'env' attribute when version_type is None."""
        add_required_version_var_to_env()
        version = "test_version"
        planned = plan.plan_recipe(RECIPE_PATH, version=version)
        assert planned.version_type is None  # sanity check
        assert "VERSION_TYPE" not in planned.env

    def test_version_type_is_present(self):
        """Test that the version_type is set correctly and matches env 'VERSION_TYPE' variable."""
        version = "test_version"
        planned = plan.plan_recipe(RECIPE_W_VERSION_TYPE, version)
        assert planned.version_type is not None  # sanity check
        assert planned.version_type == planned.env["VERSION_TYPE"], (
            "version_type mismatch with recipe.env"
        )
        assert planned.env["VERSION_TYPE"] == os.environ["VERSION_TYPE"], (
            "'version_type' recipe variable mismatch with 'VERSION_TYPE' env variable"
        )


def build_metadata_exists(key, file):
    return file == "build_metadata.json"


def source_versions_csv_exists(key, file):
    return file == "source_data_versions.csv"


@pytest.mark.usefixtures("create_buckets")
class TestRepeat(TestCase):
    def test_repeat_published_version_from_source_data_versions(self):
        import shutil
        import tempfile

        version = "21v1"
        recipe = plan.recipe_from_yaml(RECIPE_NO_DEFAULTS_PATH)

        # Create test CSV
        with tempfile.TemporaryDirectory() as tmpdir:
            tmp_path = Path(tmpdir)
            test_csv = tmp_path / "source_data_versions.csv"
            shutil.copy(SOURCE_VERSIONS_PATH, test_csv)

            def mock_resource_exists(key, version, resource_path, **kw):
                return resource_path == "source_data_versions.csv"

            def mock_pull(key, version, destination_path, filepath=None, **kw):
                if filepath == "source_data_versions.csv":
                    shutil.copy(test_csv, destination_path)
                    return {"path": destination_path}
                raise FileNotFoundError()

            set_mock_published_connector(
                {
                    "resource_exists": Mock(side_effect=mock_resource_exists),
                    "pull_versioned": Mock(side_effect=mock_pull),
                }
            )

            repeat_file = plan.repeat_build(
                PublishKey(product=recipe.name, version=version),
                recipe_file=RECIPE_NO_DEFAULTS_PATH,
            )
            repeat = plan.recipe_from_yaml(repeat_file)
            assert repeat.is_resolved
            assert repeat.version == version
            assert repeat.inputs.datasets[0].version == "v1"

    def test_repeat_build_from_source_data_versions(self):
        import shutil
        import tempfile

        recipe = plan.recipe_from_yaml(RECIPE_NO_DEFAULTS_PATH)

        # Create test CSV
        with tempfile.TemporaryDirectory() as tmpdir:
            tmp_path = Path(tmpdir)
            test_csv = tmp_path / "source_data_versions.csv"
            shutil.copy(SOURCE_VERSIONS_PATH, test_csv)

            def mock_resource_exists(key, version, resource_path, **kw):
                return resource_path == "source_data_versions.csv"

            def mock_pull(key, version, destination_path, filepath=None, **kw):
                if filepath == "source_data_versions.csv":
                    shutil.copy(test_csv, destination_path)
                    return {"path": destination_path}
                raise FileNotFoundError()

            set_mock_published_connector(
                {
                    "resource_exists": Mock(side_effect=mock_resource_exists),
                    "pull_versioned": Mock(side_effect=mock_pull),
                }
            )

            repeat_file = plan.repeat_build(
                BuildKey(product=recipe.name, build=recipe.version),
                recipe_file=RECIPE_NO_DEFAULTS_PATH,
                manual_version="21v1",
            )
            repeat = plan.recipe_from_yaml(repeat_file)
            assert repeat.is_resolved
            assert repeat.version == "21v1"
            assert repeat.inputs.datasets[0].version == "v1"

    def test_repeat_build_from_source_data_versions_fails_without_version(self):
        recipe = plan.recipe_from_yaml(RECIPE_NO_DEFAULTS_PATH)

        def mock_resource_exists(key, version, resource_path, **kw):
            return resource_path == "source_data_versions.csv"

        set_mock_published_connector(
            {"resource_exists": Mock(side_effect=mock_resource_exists)}
        )

        with pytest.raises(
            ValueError,
            match="Version must be supplied manually if repeating an older build without build_metadata.json",
        ):
            plan.repeat_build(
                BuildKey(product=recipe.name, build=recipe.version),
                recipe_file=RECIPE_NO_DEFAULTS_PATH,
            )

    def test_repeat_build_from_source_data_versions_fails_without_recipe_path(self):
        recipe = plan.recipe_from_yaml(RECIPE_NO_DEFAULTS_PATH)

        def mock_resource_exists(key, version, resource_path, **kw):
            return resource_path == "source_data_versions.csv"

        set_mock_published_connector(
            {"resource_exists": Mock(side_effect=mock_resource_exists)}
        )

        with pytest.raises(
            ValueError,
            match="Recipe file for template must be supplied in if repeating an older build without build_metadata.json",
        ):
            plan.repeat_build(
                BuildKey(product=recipe.name, build=recipe.version),
                manual_version="22v1",
            )

    def test_repeat_build_from_source_data_versions_fails_with_missing_source(self):
        import shutil
        import tempfile

        recipe = plan.recipe_from_yaml(RECIPE_PATH)

        # Create test CSV
        with tempfile.TemporaryDirectory() as tmpdir:
            tmp_path = Path(tmpdir)
            test_csv = tmp_path / "source_data_versions.csv"
            shutil.copy(SOURCE_VERSIONS_PATH, test_csv)

            def mock_resource_exists(key, version, resource_path, **kw):
                return resource_path == "source_data_versions.csv"

            def mock_pull(key, version, destination_path, filepath=None, **kw):
                if filepath == "source_data_versions.csv":
                    shutil.copy(test_csv, destination_path)
                    return {"path": destination_path}
                raise FileNotFoundError()

            set_mock_published_connector(
                {
                    "resource_exists": Mock(side_effect=mock_resource_exists),
                    "pull_versioned": Mock(side_effect=mock_pull),
                }
            )

            with pytest.raises(
                Exception,
                match="Dataset found in template recipe not found in historical source data versions",
            ):
                plan.repeat_build(
                    BuildKey(product=recipe.name, build=recipe.version),
                    recipe_file=RECIPE_PATH,
                    manual_version="22v1",
                )

    def test_repeat_from_build_metadata(self):
        import shutil
        import tempfile

        # Create test file
        with tempfile.TemporaryDirectory() as tmpdir:
            tmp_path = Path(tmpdir)
            test_file = tmp_path / "build_metadata.json"
            shutil.copy(BUILD_METADATA_PATH, test_file)

            def mock_resource_exists(key, version, resource_path, **kw):
                return resource_path == "build_metadata.json"

            def mock_pull(key, version, destination_path, filepath=None, **kw):
                if filepath == "build_metadata.json":
                    # like the connector: a suffixless destination is a directory
                    pulled = Path(destination_path) / filepath
                    shutil.copy(test_file, pulled)
                    return {"path": pulled}
                raise FileNotFoundError()

            set_mock_published_connector(
                {
                    "resource_exists": Mock(side_effect=mock_resource_exists),
                    "pull_versioned": Mock(side_effect=mock_pull),
                }
            )

            # Without a recipe file the lock lands at ./recipe.lock.yml: keep it in tmp.
            repeat_file = plan.repeat_build(
                PublishKey(product="Tester", version="dummy"),
                recipe_file=tmp_path / "recipe.yml",
            )
            repeat = plan.recipe_from_yaml(repeat_file)
            assert repeat.is_resolved
            assert repeat.version == "22v1"
            assert repeat.inputs.datasets[0].version == "v1"

    def test_no_record_found(self):
        # Mock connector that has no files
        set_mock_published_connector({"resource_exists": Mock(return_value=False)})

        with pytest.raises(
            Exception,
            match="Neither 'build_metadata.json' nor 'source_data_versions.csv' can be found.",
        ):
            plan.repeat_build(PublishKey(product=PRODUCT, version="version"))


@pytest.fixture(scope="function")
def reset_connectors():
    connector_registry.reload()


class TestConnectors:
    def test_unknown_connector(self, reset_connectors):
        connector_registry.connectors.clear()
        with pytest.raises(
            Exception,
            match=ConnectorRegistry.MISSING_CONN_ERROR_PREFIX,
        ):
            plan.plan_recipe(RECIPE_W_MULTIPLE_SOURCES)

    def test_plan_version_resolution(self, reset_connectors):
        MOCK_FRESHEST_VERSION = "2025"
        CONNECTOR_NAME = "edm.custom"

        # Mock the published connector to avoid S3 access during VERSION_PREV lookup
        set_mock_published_connector({"list_versions": []})

        edm_custom_mock = MagicMock(
            list_versions=Mock(return_value=[MOCK_FRESHEST_VERSION, "2024"])
        )
        edm_custom_mock.conn_type = "edm.custom"

        connector_registry.connectors.register(edm_custom_mock)
        recipe = plan.plan_recipe(RECIPE_W_MULTIPLE_SOURCES)

        edm_custom_mock.list_versions.assert_called_once()
        edm_custom_mock.get_latest_version.assert_not_called()
        resolved_custom_dataset = [
            ds for ds in recipe.inputs.datasets if ds.source == CONNECTOR_NAME
        ][0]

        assert resolved_custom_dataset.version == MOCK_FRESHEST_VERSION, (
            "The recipe should have the mock version applied"
        )


class TestPlanStageConfs(TestCase):
    def test_planning_conf(self):
        MY_BUILD_NOTE = "note about my build"
        os.environ["BUILD_NOTE"] = MY_BUILD_NOTE
        unplanned = plan.recipe_from_yaml(RECIPE_W_STAGES)
        assert not unplanned.is_resolved(), (
            "The recipe has unresolved vars, so it should not be considered resolved"
        )

        planned = plan.plan_recipe(RECIPE_W_STAGES)

        connector_args = planned.stage_config["builds.build"].connector_args or []

        build_note = [c.value for c in connector_args if c.name == "build_note"][0]
        assert MY_BUILD_NOTE == build_note

    def test_unresolvable_var(self):
        with self.assertRaises(Exception) as e:
            plan.recipe_from_yaml(RECIPE_W_UNRESOLVABLE_STAGES)

        assert StageConfigValue.UNRESOLVABLE_ERROR in str(e.exception), (
            "The error should mention that the stage var is unresolvable."
        )


SIMPLE_LOCK_PATH = RESOURCES_DIR / "simple.lock.yml"
SIMPLE_NO_PG_LOCK_PATH = RESOURCES_DIR / "simple_no_pg.lock.yml"


class TestWriteSourceDataVersions(TestCase):
    def test_includes_archive_date_column(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            lock_path = Path(tmpdir) / "simple.lock.yml"
            lock_path.write_text(SIMPLE_LOCK_PATH.read_text())
            plan.write_source_data_versions(lock_path)
            df = pd.read_csv(Path(tmpdir) / "source_data_versions.csv")
        assert "archive_date" in df.columns
        assert list(df["archive_date"]) == ["2024-06-01"] * len(df)

    def test_archive_date_none_writes_empty_string(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            lock_path = Path(tmpdir) / "simple_no_pg.lock.yml"
            lock_path.write_text(SIMPLE_NO_PG_LOCK_PATH.read_text())
            plan.write_source_data_versions(lock_path)
            df = pd.read_csv(
                Path(tmpdir) / "source_data_versions.csv",
                dtype=str,
                keep_default_na=False,
            )
        assert list(df["archive_date"]) == [""] * len(df)

    def test_includes_url_column(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            lock_path = Path(tmpdir) / "simple.lock.yml"
            lock_path.write_text(SIMPLE_LOCK_PATH.read_text())
            plan.write_source_data_versions(lock_path)
            df = pd.read_csv(Path(tmpdir) / "source_data_versions.csv")
        assert "url" in df.columns
        assert list(df["url"]) == ["https://example.com/data"] * len(df)

    def test_url_none_writes_empty_string(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            lock_path = Path(tmpdir) / "simple_no_pg.lock.yml"
            lock_path.write_text(SIMPLE_NO_PG_LOCK_PATH.read_text())
            plan.write_source_data_versions(lock_path)
            df = pd.read_csv(
                Path(tmpdir) / "source_data_versions.csv",
                dtype=str,
                keep_default_na=False,
            )
        assert list(df["url"]) == [""] * len(df)


@pytest.mark.parametrize(
    "datasets",
    [
        # same name, different extensions
        [{"name": "t", "format": "csv"}, {"name": "t", "format": "geoparquet"}],
        # layers of one gdb
        [
            {"name": "a", "filename": "x.zip", "format": "gdb"},
            {"name": "b", "filename": "x.zip", "format": "gdb"},
        ],
        # same table, two layers of one gpkg
        [
            {"name": "t", "format": "gpkg", "custom": {"layer": "pts"}},
            {"name": "t", "format": "gpkg", "custom": {"layer": "polys"}},
        ],
    ],
)
def test_export_filenames_without_collisions_are_valid(datasets):
    BuildExports(datasets=datasets)


@pytest.mark.parametrize(
    "datasets, match",
    [
        # geoparquet's default extension is .parquet
        (
            [{"name": "t", "format": "parquet"}, {"name": "t", "format": "geoparquet"}],
            "more than one format",
        ),
        # shp and gdb both default to .zip
        (
            [{"name": "t", "format": "shp"}, {"name": "t", "format": "gdb"}],
            "more than one format",
        ),
        (
            [
                {"name": "a", "filename": "x.csv", "format": "csv"},
                {"name": "b", "filename": "x.csv", "format": "csv"},
            ],
            "written by 2 entries",
        ),
        (
            [
                {"name": "a", "filename": "x.gpkg", "format": "gpkg"},
                {
                    "name": "b",
                    "filename": "x.gpkg",
                    "format": "gpkg",
                    "custom": {"layer": "a"},
                },
            ],
            "duplicate layers",
        ),
    ],
)
def test_export_filename_collisions_raise(datasets, match):
    with pytest.raises(ValueError, match=match):
        BuildExports(datasets=datasets)


TEMPLATED_VERSION_RECIPE = """
name: t
product: t
version: 26c
inputs:
  datasets: []
exports:
  datasets:
    - name: a
      format: gdb
      filename: nyclion_{{ version }}.zip
    - name: b
      format: gdb
      filename: v{{ version | upper }}_Districts.gdb.zip
"""


def _templated_filenames(tmp_path, **kwargs):
    path = tmp_path / "recipe.yml"
    path.write_text(TEMPLATED_VERSION_RECIPE)
    recipe = plan.recipe_from_yaml(path, vars={}, **kwargs)
    return [d.filename for d in recipe.exports.datasets]


def test_recipe_template_uses_top_level_version(tmp_path):
    assert _templated_filenames(tmp_path) == [
        "nyclion_26c.zip",
        "v26C_Districts.gdb.zip",
    ]


def test_recipe_template_version_override(tmp_path):
    assert _templated_filenames(tmp_path, version="26d") == [
        "nyclion_26d.zip",
        "v26D_Districts.gdb.zip",
    ]


_VERSIONED_PACKAGE_RECIPE = """
name: t
product: db-test
version_strategy: first_of_month
{base}
inputs:
  datasets: []
{package}
"""


def _versioned_package_recipe(tmp_path, name, base="", package=""):
    path = tmp_path / name
    path.write_text(_VERSIONED_PACKAGE_RECIPE.format(base=base, package=package))
    return path


def test_plan_renders_package_filenames_with_the_resolved_version(
    tmp_path, monkeypatch
):
    """A recipe without a version: `{{ version }}` renders with the one planning
    resolves, and the lock keeps it."""
    monkeypatch.setattr(plan, "resolve_version", lambda recipe: "26v1")
    path = _versioned_package_recipe(
        tmp_path,
        "recipe.yml",
        package="""package:
  files:
  - {dataset: d, input: x.csv, format: copy, filename: "x_{{ version }}.csv"}""",
    )
    planned = plan.plan_recipe(path)
    assert planned.version == "26v1"
    assert planned.package and planned.package.files[0].output_filename == "x_26v1.csv"

    lock = plan.generate_lock_file(path, planned, output_path=tmp_path / "r.lock.yml")
    reread = plan.recipe_from_yaml(lock)
    assert reread.package and reread.package.files[0].output_filename == "x_26v1.csv"


def test_plan_derived_recipe_inherits_package(tmp_path, monkeypatch):
    """A derived recipe without a package section packages as its base; one with its
    own replaces the base's whole."""
    monkeypatch.setattr(plan, "resolve_version", lambda recipe: "26v1")
    _versioned_package_recipe(
        tmp_path,
        "base.yml",
        package="""package:
  files:
  - {dataset: d, input: x.csv, format: copy, filename: "x_{{ version }}.csv"}
  - {dataset: d, input: y.csv, format: copy}""",
    )
    inherits = _versioned_package_recipe(
        tmp_path, "minor.yml", base="base_recipe: base.yml"
    )
    planned = plan.plan_recipe(inherits)
    assert planned.package
    assert [f.output_filename for f in planned.package.files] == ["x_26v1.csv", "y.csv"]

    own = _versioned_package_recipe(
        tmp_path,
        "own.yml",
        base="base_recipe: base.yml",
        package="""package:
  files:
  - {dataset: e, input: z.csv, format: copy}""",
    )
    planned = plan.plan_recipe(own)
    assert planned.package
    assert [f.output_filename for f in planned.package.files] == ["z.csv"]

from pathlib import Path
from unittest import TestCase
from unittest.mock import MagicMock, patch

import pandas as pd
import pytest

from dcpy.lifecycle.builds import load
from dcpy.lifecycle.builds.models import (
    ImportedDataset,
    InputDataset,
    InputDatasetDestination,
    LoadResult,
)
from dcpy.lifecycle.stores import recipes

from .conftest import RESOURCES_DIR, TEMP_DATA_PATH

RECIPE_PATH = RESOURCES_DIR / "simple.lock.yml"
RECIPE_PATH_NO_PG = RESOURCES_DIR / "simple_no_pg.lock.yml"
REQUIRED_VERSION_ENV_VAR = "VERSION_PREV"

CSV = RESOURCES_DIR / "test.csv"
PARQUET = RESOURCES_DIR / "test.parquet"

_test_df = pd.DataFrame(
    [["1", "2", "test"], ["3", "4", "test"]], columns=["a", "b", "name"]
)
_test_df_numeric = _test_df.astype({"a": int, "b": int})


def _mock_preprocessor(name, df):
    df["name"] = name
    return df


def _mock_fetch_csv(ds, _):
    out_path = TEMP_DATA_PATH / f"{ds.id}.csv"
    _test_df.to_csv(out_path, index=False)
    return out_path


def _mock_fetch_parquet(ds, _=None):
    out_path = TEMP_DATA_PATH / f"{ds.id}.parquet"
    _test_df.to_parquet(out_path, index=False)
    return out_path


@pytest.mark.usefixtures("file_setup_teardown")
@pytest.mark.usefixtures("create_buckets")
class TestImportDatasets(TestCase):
    def test_import_parquet_file(self):
        # recipes.fetch_dataset = MagicMock(side_effect=_mock_fetch_parquet)

        ds = InputDataset(
            id="test",
            version="1",
            import_as="new_table_name",
            file_type=recipes.DatasetType.parquet,
            destination=InputDatasetDestination.file,
        )
        res = load.import_dataset(ds, Path("./"), None)
        assert isinstance(res.destination, Path)
        assert res.destination.exists()

    def test_no_version_fails(self):
        ds = InputDataset(id="test")
        with pytest.raises(Exception, match=load.ERROR_UNRESOLVED_DATASET_VERSION):
            load.import_dataset(ds, Path("./"), None)

    def test_unresolved_version_fails(self):
        ds = InputDataset(id="test", version="freshest")
        with pytest.raises(Exception, match=load.ERROR_UNRESOLVED_DATASET_VERSION):
            load.import_dataset(ds, Path("./"), None)

    def test_unresolved_filetype(self):
        ds = InputDataset(id="test", version="1")
        with pytest.raises(Exception, match=load.ERROR_UNRESOLVED_FILE_TYPE):
            load.import_dataset(ds, Path("./"), None)


class TestGetDataset:
    load_result = LoadResult(
        name="test",
        build_name="test",
        datasets={
            "df": {
                "df_version": ImportedDataset(
                    id="df",
                    version="df",
                    file_type=recipes.DatasetType.csv,
                    destination=_test_df,
                    destination_type=InputDatasetDestination.df,
                )
            },
            "pg_dump": {
                "pg_version": ImportedDataset(
                    id="pg_dump",
                    version="pg_dump",
                    file_type=recipes.DatasetType.pg_dump,
                    destination="pg_dump",
                    destination_type=InputDatasetDestination.postgres,
                )
            },
            "csv": {
                "csv_version": ImportedDataset(
                    id="csv",
                    version="csv",
                    file_type=recipes.DatasetType.csv,
                    destination=CSV,
                    destination_type=InputDatasetDestination.file,
                )
            },
            "parquet": {
                "parquet_version": ImportedDataset(
                    id="parquet",
                    version="parquet",
                    file_type=recipes.DatasetType.parquet,
                    destination=PARQUET,
                    destination_type=InputDatasetDestination.file,
                )
            },
            "folder": {
                "folder_version": ImportedDataset(
                    id="folder",
                    version="folder",
                    file_type=recipes.DatasetType.parquet,
                    destination=RESOURCES_DIR,
                    destination_type=InputDatasetDestination.file,
                )
            },
        },
    )

    def test_df_from_df(self):
        df = load.get_imported_df(self.load_result, "df")
        assert df.equals(_test_df)

    @patch("dcpy.utils.postgres.PostgresClient")
    def test_df_from_pg(self, pg_client):
        _df = load.get_imported_df(self.load_result, "pg_dump")
        pg_client.return_value.read_table_df.assert_called_with("pg_dump")

    def test_df_from_csv(self):
        df = load.get_imported_df(self.load_result, "csv")
        assert df.equals(_test_df_numeric)

    def test_df_from_parquet(self):
        df = load.get_imported_df(self.load_result, "parquet")
        assert df.equals(_test_df)

    def test_df_from_invalid_path(self):
        with pytest.raises(Exception, match="cannot be simply read by pandas"):
            load.get_imported_df(self.load_result, "folder")

    def test_df_impossible_case(self):
        with pytest.raises(Exception, match="Unknown type of imported dataset"):
            res = MagicMock()
            res.get_latest_version_str = lambda _: "version"
            res.datasets = {"df": {"version": MagicMock()}}
            load.get_imported_df(res, "df")

    def test_filepath(self):
        assert load.get_imported_filepath(self.load_result, "csv") == CSV

    @pytest.mark.parametrize("ds", ["df", "pg_dump"])
    def test_filepath_errors(self, ds):
        with pytest.raises(Exception, match="Cannot get imported file"):
            load.get_imported_filepath(self.load_result, ds)

    def test_filepath_impossible_case(self):
        with pytest.raises(Exception, match="Cannot get imported file of dataset"):
            res = MagicMock()
            res.get_latest_version_str = lambda _: "version"
            res.datasets = {"df": {"version": MagicMock()}}
            load.get_imported_filepath(res, "df")

    def test_file(self):
        with load.get_imported_file(self.load_result, "csv") as stream:
            df = pd.read_csv(stream, dtype=str)
        assert df.equals(_test_df)


class TestCachedLoad:
    """The cache is keyed by dataset id, but tables are named by `import_as`."""

    @staticmethod
    def _recipe():
        recipe = MagicMock()
        recipe.name = "Tester"
        recipe.inputs.datasets = [
            InputDataset(
                name="multi_layer_source",
                import_as="layer_b",
                version="v1",
                file_type=recipes.DatasetType.csv,
                destination=InputDatasetDestination.postgres,
            )
        ]
        return recipe

    def _load(self, table_exists: bool):
        pg_client = MagicMock()
        pg_client.table_or_view_exists.return_value = table_exists
        # source_data_versions reports the *dataset id*, so the cache looks populated
        # for every layer of a multi-layer source once any one of them is cached.
        versions = pd.DataFrame(
            [{"schema_name": "multi_layer_source", "v": "v1", "file_type": "csv"}]
        )
        with (
            patch.object(load.postgres, "PostgresClient", return_value=pg_client),
            patch.object(load, "get_source_data_versions", return_value=versions),
            patch.object(load, "setup_build_pg_schema"),
            patch.object(load.data_loader, "pull_dataset", return_value=CSV),
            patch.object(
                load,
                "import_dataset",
                return_value=ImportedDataset(
                    id="multi_layer_source",
                    version="v1",
                    file_type=recipes.DatasetType.csv,
                    destination="layer_b",
                    destination_type=InputDatasetDestination.postgres,
                ),
            ) as import_dataset,
        ):
            load.load_source_data_from_resolved_recipe(
                self._recipe(),
                cache_schema="recipe_cache",
                cached_entity_type=load.CachedEntityType.view,
                target_schema="build_schema",
                _write_metadata_file=False,
            )
        return pg_client, import_dataset

    def test_uses_cache_when_table_present(self):
        pg_client, import_dataset = self._load(table_exists=True)
        pg_client.create_view.assert_called_once_with("layer_b", "recipe_cache")
        import_dataset.assert_not_called()

    def test_falls_back_to_pull_when_table_absent(self):
        pg_client, import_dataset = self._load(table_exists=False)
        pg_client.table_or_view_exists.assert_called_once_with(
            "layer_b", schema="recipe_cache"
        )
        pg_client.create_view.assert_not_called()
        import_dataset.assert_called_once()


class TestLoadSingleDataset:
    """load_single_dataset_from_resolved_recipe filters to one dataset, then delegates
    to load_source_data_from_resolved_recipe for the actual pull/import."""

    @staticmethod
    def _recipe():
        recipe = MagicMock()
        recipe.name = "Tester"
        recipe.inputs.datasets = [
            InputDataset(
                id="wanted",
                version="v1",
                file_type=recipes.DatasetType.parquet,
                destination=InputDatasetDestination.duckdb,
            ),
            InputDataset(
                id="multi",
                import_as="layer_a",
                version="v1",
                file_type=recipes.DatasetType.csv,
                destination=InputDatasetDestination.postgres,
            ),
            InputDataset(
                id="multi",
                import_as="layer_b",
                version="v1",
                file_type=recipes.DatasetType.csv,
                destination=InputDatasetDestination.postgres,
            ),
        ]
        recipe.inputs.model_copy = lambda update: MagicMock(datasets=update["datasets"])
        recipe.model_copy = lambda update: MagicMock(inputs=update["inputs"])
        return recipe

    def test_filters_to_matching_dataset_id(self):
        with patch.object(load, "load_source_data_from_resolved_recipe") as delegate:
            load.load_single_dataset_from_resolved_recipe(self._recipe(), "wanted")
        (subset_recipe,), _ = delegate.call_args
        assert [ds.id for ds in subset_recipe.inputs.datasets] == ["wanted"]

    def test_import_as_disambiguates_duplicate_ids(self):
        with patch.object(load, "load_source_data_from_resolved_recipe") as delegate:
            load.load_single_dataset_from_resolved_recipe(
                self._recipe(), "multi", import_as="layer_b"
            )
        (subset_recipe,), _ = delegate.call_args
        assert [ds.import_as for ds in subset_recipe.inputs.datasets] == ["layer_b"]

    def test_no_match_raises(self):
        with pytest.raises(ValueError, match="No dataset with id 'missing'"):
            load.load_single_dataset_from_resolved_recipe(self._recipe(), "missing")

    def test_no_match_for_import_as_raises(self):
        with pytest.raises(ValueError, match="No dataset with id 'multi'"):
            load.load_single_dataset_from_resolved_recipe(
                self._recipe(), "multi", import_as="layer_c"
            )


class TestPostgresSetup:
    """Postgres is connected to, and its build schema cleared, only when at least one
    input loads into Postgres - `clear_pg_schema` defaults to True, so an all-DuckDB
    recipe must not touch Postgres despite it."""

    @staticmethod
    def _recipe(*destinations: InputDatasetDestination):
        recipe = MagicMock()
        recipe.name = "Tester"
        recipe.inputs.datasets = [
            InputDataset(
                id=f"ds_{i}",
                version="v1",
                file_type=recipes.DatasetType.parquet,
                destination=destination,
            )
            for i, destination in enumerate(destinations)
        ]
        return recipe

    def _load(self, recipe, tmp_path, **kwargs):
        with (
            patch.object(
                load.build_config, "get_build_output_dir", return_value=tmp_path
            ),
            patch.object(
                load.build_config, "get_duckdb_path", return_value=tmp_path / "x.duckdb"
            ),
            patch.object(load.postgres, "PostgresClient") as pg_client_cls,
            patch.object(load.duckdb_utils, "DuckDBClient") as duckdb_client_cls,
            patch.object(load, "setup_build_pg_schema") as setup_pg,
            patch.object(load.data_loader, "pull_dataset", return_value=PARQUET),
            patch.object(
                load,
                "import_dataset",
                side_effect=lambda ds, *_: ImportedDataset.from_input(ds, ds.id),
            ) as import_dataset,
        ):
            load.load_source_data_from_resolved_recipe(
                recipe,
                target_schema="build_schema",
                _write_metadata_file=False,
                **kwargs,
            )
        return pg_client_cls, duckdb_client_cls, setup_pg, import_dataset

    def test_duckdb_only_recipe_never_touches_postgres(self, tmp_path):
        recipe = self._recipe(
            InputDatasetDestination.duckdb, InputDatasetDestination.duckdb
        )
        pg_client_cls, duckdb_client_cls, setup_pg, import_dataset = self._load(
            recipe, tmp_path, clear_pg_schema=True
        )
        pg_client_cls.assert_not_called()
        setup_pg.assert_not_called()
        duckdb_client_cls.assert_called_once()
        assert all(call.args[2] is None for call in import_dataset.call_args_list)

    def test_postgres_recipe_clears_schema(self, tmp_path):
        recipe = self._recipe(
            InputDatasetDestination.postgres, InputDatasetDestination.duckdb
        )
        pg_client_cls, _, setup_pg, _ = self._load(recipe, tmp_path)
        pg_client_cls.assert_called_once_with(schema="build_schema")
        setup_pg.assert_called_once_with(pg_client_cls.return_value)

    def test_postgres_recipe_keeps_schema_when_asked(self, tmp_path):
        recipe = self._recipe(InputDatasetDestination.postgres)
        pg_client_cls, _, setup_pg, _ = self._load(
            recipe, tmp_path, clear_pg_schema=False
        )
        pg_client_cls.assert_called_once_with(schema="build_schema")
        setup_pg.assert_not_called()

    def test_logs_skipped_postgres_for_duckdb_only_recipe(self, tmp_path, caplog):
        recipe = self._recipe(InputDatasetDestination.duckdb)
        with caplog.at_level("INFO", logger="dcpy"):
            self._load(recipe, tmp_path, clear_pg_schema=True)
        assert "no inputs load into Postgres" in caplog.text
        assert "Clearing Postgres schema" not in caplog.text

    def test_logs_cleared_schema_for_postgres_recipe(self, tmp_path, caplog):
        recipe = self._recipe(InputDatasetDestination.postgres)
        with caplog.at_level("INFO", logger="dcpy"):
            self._load(recipe, tmp_path)
        assert "Clearing Postgres schema build_schema" in caplog.text


def test_load_pulls_into_the_input_cache_after_preparing_it(tmp_path, monkeypatch):
    """Inputs go to the input cache (DCPY_LIFECYCLE_CACHE_DIR), which is pruned first, keeping
    every version the recipe needs. One whose connector isn't registered is left out."""
    from dcpy.lifecycle import config

    cache = tmp_path / "cache"
    monkeypatch.setenv(config.CACHE_DIR_ENV, str(cache))
    recipe = MagicMock()
    recipe.name = "Tester"
    recipe.inputs.datasets = [
        InputDataset(
            id=name,
            version="v1",
            source=source,
            file_type=recipes.DatasetType.csv,
            destination=InputDatasetDestination.file,
        )
        for name, source in [("a", "registered"), ("b", "unregistered")]
    ]

    def pull_dir(ds, root):
        if ds.source == "unregistered":
            raise KeyError(ds.source)
        return root / ds.id / ds.version

    with (
        patch.object(load.data_loader, "pull_dir", side_effect=pull_dir),
        patch.object(load.input_cache, "prepare") as prepare,
        patch.object(load.data_loader, "pull_dataset", return_value=CSV) as pull,
    ):
        load.load_source_data_from_resolved_recipe(
            recipe, target_schema="build_schema", _write_metadata_file=False
        )

    prepare.assert_called_once_with(cache, {cache / "a" / "v1"})
    assert [c.kwargs["root"] for c in pull.call_args_list] == [cache, cache]

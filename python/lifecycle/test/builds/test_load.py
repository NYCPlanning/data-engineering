from pathlib import Path
from unittest import TestCase
from unittest.mock import MagicMock, patch

import pandas as pd
import pytest

from dcpy.lifecycle import input_cache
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

    def test_import_into_an_engine_by_destination(self):
        ds = InputDataset(
            id="test",
            version="1",
            file_type=recipes.DatasetType.parquet,
            destination=InputDatasetDestination.duckdb,
        )
        engines = {"postgres": MagicMock(), "duckdb": MagicMock()}
        with patch.object(
            load.data_loader, "load_dataset_into_engine", return_value="s.test"
        ) as load_into:
            res = load.import_dataset(ds, Path("x.parquet"), engines)
        load_into.assert_called_once_with(
            ds, "duckdb", engines["duckdb"], Path("x.parquet")
        )
        assert res.destination == "s.test"

    def test_no_destination_goes_into_postgres(self):
        ds = InputDataset(id="test", version="1", file_type=recipes.DatasetType.csv)
        engines = {"postgres": MagicMock()}
        with patch.object(
            load.data_loader, "load_dataset_into_engine", return_value="s.test"
        ) as load_into:
            load.import_dataset(ds, Path("x.csv"), engines)
        assert load_into.call_args.args[1:3] == ("postgres", engines["postgres"])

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

    @patch.object(load.build_engine, "get")
    def test_df_from_pg(self, get_engine):
        _df = load.get_imported_df(self.load_result, "pg_dump")
        get_engine.assert_called_once_with("postgres", schema="test")
        get_engine.return_value.read_table_df.assert_called_with("pg_dump")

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
        build, cache = MagicMock(), MagicMock()
        build.relation.side_effect = lambda name: f'"build_schema"."{name}"'
        cache.relation.side_effect = lambda name: f'"recipe_cache"."{name}"'
        cache.table_exists.return_value = table_exists
        engines = {"build_schema": build, "recipe_cache": cache}
        # source_data_versions reports the *dataset id*, so the cache looks populated
        # for every layer of a multi-layer source once any one of them is cached.
        versions = pd.DataFrame(
            [{"schema_name": "multi_layer_source", "v": "v1", "file_type": "csv"}]
        )
        with (
            patch.object(
                load.build_engine,
                "get",
                side_effect=lambda name, schema, path=None: engines[schema],
            ),
            patch.object(load, "get_source_data_versions", return_value=versions),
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
        return build, cache, import_dataset

    def test_uses_cache_when_table_present(self):
        build, _, import_dataset = self._load(table_exists=True)
        build.execute_query.assert_called_once_with(
            'CREATE VIEW "build_schema"."layer_b" AS '
            'SELECT * FROM "recipe_cache"."layer_b"'
        )
        import_dataset.assert_not_called()

    def test_falls_back_to_pull_when_table_absent(self):
        build, cache, import_dataset = self._load(table_exists=False)
        cache.table_exists.assert_called_once_with("layer_b")
        build.execute_query.assert_not_called()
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
        engines: dict[str, MagicMock] = {}

        def get_engine(name, schema, path=None):
            engines[name] = MagicMock(schema=schema, path=path)
            return engines[name]

        with (
            patch.object(
                load.build_config, "get_build_output_dir", return_value=tmp_path
            ),
            patch.object(
                load.build_engine, "duckdb_path", return_value=tmp_path / "x.duckdb"
            ),
            patch.object(load.build_engine, "get", side_effect=get_engine),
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
        return engines, import_dataset

    def test_duckdb_only_recipe_never_touches_postgres(self, tmp_path):
        recipe = self._recipe(
            InputDatasetDestination.duckdb, InputDatasetDestination.duckdb
        )
        engines, import_dataset = self._load(recipe, tmp_path, clear_pg_schema=True)
        assert list(engines) == ["duckdb"]
        assert engines["duckdb"].path == tmp_path / "x.duckdb"
        engines["duckdb"].clear_schema.assert_not_called()
        assert all(
            list(call.args[2]) == ["duckdb"] for call in import_dataset.call_args_list
        )

    def test_duckdb_schema_cleared_when_asked(self, tmp_path):
        recipe = self._recipe(InputDatasetDestination.duckdb)
        engines, _ = self._load(recipe, tmp_path, clear_duckdb_schema=True)
        engines["duckdb"].clear_schema.assert_called_once_with()

    def test_postgres_recipe_clears_schema(self, tmp_path):
        recipe = self._recipe(
            InputDatasetDestination.postgres, InputDatasetDestination.duckdb
        )
        engines, _ = self._load(recipe, tmp_path)
        assert engines["postgres"].schema == "build_schema"
        engines["postgres"].clear_schema.assert_called_once_with()

    def test_postgres_recipe_keeps_schema_when_asked(self, tmp_path):
        recipe = self._recipe(InputDatasetDestination.postgres)
        engines, _ = self._load(recipe, tmp_path, clear_pg_schema=False)
        assert engines["postgres"].schema == "build_schema"
        engines["postgres"].clear_schema.assert_not_called()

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
    """The input cache (DCPY_LIFECYCLE_CACHE_DIR) is pruned first, keeping every version the
    recipe needs. One whose connector isn't registered is left out. A dataset the cache doesn't
    have is pulled into the run's folder, and one whose connector can't say where goes straight
    to the cache."""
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
            destination=InputDatasetDestination.df,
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
        patch.object(load, "import_dataset", side_effect=_imported),
    ):
        load.load_source_data_from_resolved_recipe(
            recipe, target_schema="build_schema", _write_metadata_file=False
        )

    prepare.assert_called_once_with(cache, {cache / "a" / "v1"})
    staging = config.local_data_path_for_stage(load.LIFECYCLE_STAGE)
    assert [c.kwargs["root"] for c in pull.call_args_list] == [staging, cache]


def _imported(ds, path, engines):
    return load.ImportedDataset.from_input(ds, str(path))


def _load_one_file_input(
    tmp_path,
    monkeypatch,
    *,
    cached: bool,
    size: int,
    limit: str,
    destination=InputDatasetDestination.df,
):
    from dcpy.lifecycle import config

    cache = tmp_path / "cache"
    monkeypatch.setenv(config.CACHE_DIR_ENV, str(cache))
    monkeypatch.setenv(input_cache.MAX_ENTRY_GIB_ENV, limit)
    monkeypatch.setitem(config.CONF, "local_data_path", str(tmp_path / "run"))
    recipe = MagicMock()
    recipe.name = "Tester"
    recipe.inputs.datasets = [
        InputDataset(
            id="a",
            version="v1",
            source="registered",
            file_type=recipes.DatasetType.csv,
            destination=destination,
        )
    ]
    if cached:
        (cache / "a" / "v1").mkdir(parents=True)
        (cache / "a" / "v1" / "a.csv").write_bytes(b"x" * size)

    def pull_dataset(ds, stage, root):
        path = root / ds.id / ds.version
        path.mkdir(parents=True, exist_ok=True)
        (path / "a.csv").write_bytes(b"x" * size)
        return path / "a.csv"

    with (
        patch.object(
            load.data_loader,
            "pull_dir",
            side_effect=lambda ds, root: root / ds.id / ds.version,
        ),
        patch.object(load.data_loader, "pull_dataset", side_effect=pull_dataset),
        patch.object(load, "import_dataset", side_effect=_imported),
    ):
        load.load_source_data_from_resolved_recipe(
            recipe, target_schema="build_schema", _write_metadata_file=False
        )
    return cache / "a" / "v1", config.local_data_path_for_stage(
        load.LIFECYCLE_STAGE
    ) / "a" / "v1"


def test_small_pulled_input_moves_into_the_cache_after_the_load(tmp_path, monkeypatch):
    cached, staged = _load_one_file_input(
        tmp_path, monkeypatch, cached=False, size=10, limit="1"
    )
    assert (cached / "a.csv").exists()
    assert not staged.exists()


def test_big_pulled_input_is_deleted_after_the_load(tmp_path, monkeypatch):
    cached, staged = _load_one_file_input(
        tmp_path, monkeypatch, cached=False, size=2000, limit="0.000001"
    )
    assert not cached.exists()
    assert not staged.exists()


def test_cached_input_is_used_in_place(tmp_path, monkeypatch):
    cached, staged = _load_one_file_input(
        tmp_path, monkeypatch, cached=True, size=2000, limit="0.000001"
    )
    assert (cached / "a.csv").exists()
    assert not staged.exists()


def test_big_input_read_by_several_layers_is_pulled_once(tmp_path, monkeypatch):
    from dcpy.lifecycle import config

    cache = tmp_path / "cache"
    monkeypatch.setenv(config.CACHE_DIR_ENV, str(cache))
    monkeypatch.setenv(input_cache.MAX_ENTRY_GIB_ENV, "0.000001")
    monkeypatch.setitem(config.CONF, "local_data_path", str(tmp_path / "run"))
    recipe = MagicMock()
    recipe.name = "Tester"
    recipe.inputs.datasets = [
        InputDataset(
            id="gdb",
            version="v1",
            source="registered",
            file_type=recipes.DatasetType.csv,
            destination=InputDatasetDestination.df,
            import_as=layer,
        )
        for layer in ["one", "two", "three"]
    ]
    downloads = []

    def pull_dataset(ds, stage, root):
        path = root / ds.id / ds.version
        if not path.exists():
            downloads.append(path)
            path.mkdir(parents=True)
            (path / "a.csv").write_bytes(b"x" * 2000)
        return path / "a.csv"

    with (
        patch.object(
            load.data_loader,
            "pull_dir",
            side_effect=lambda ds, root: root / ds.id / ds.version,
        ),
        patch.object(load.data_loader, "pull_dataset", side_effect=pull_dataset),
        patch.object(load, "import_dataset", side_effect=_imported),
    ):
        load.load_source_data_from_resolved_recipe(
            recipe, target_schema="build_schema", _write_metadata_file=False
        )

    staged = config.local_data_path_for_stage(load.LIFECYCLE_STAGE) / "gdb" / "v1"
    assert downloads == [staged]
    assert not staged.exists()
    assert not (cache / "gdb").exists()


def test_file_input_is_pulled_straight_into_the_cache(tmp_path, monkeypatch):
    cached, staged = _load_one_file_input(
        tmp_path,
        monkeypatch,
        cached=False,
        size=2000,
        limit="0.000001",
        destination=InputDatasetDestination.file,
    )
    assert (cached / "a.csv").exists()
    assert not staged.exists()

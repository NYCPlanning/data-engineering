import os
from collections import defaultdict
from collections.abc import Mapping
from enum import StrEnum
from pathlib import Path

import pandas as pd
import typer
import yaml

from dcpy.lifecycle import config, data_loader, input_cache
from dcpy.lifecycle.builds import config as build_config
from dcpy.lifecycle.builds import engine as build_engine
from dcpy.lifecycle.builds import metadata, plan, utils
from dcpy.lifecycle.builds.models import (
    BuildMetadata,
    ImportedDataset,
    InputDataset,
    InputDatasetDestination,
    LoadResult,
)
from dcpy.utils.engines import Engine
from dcpy.utils.logging import logger

LIFECYCLE_STAGE = "builds.load"


class CachedEntityType(StrEnum):
    view = "view"
    copy = "copy"


ERROR_UNRESOLVED_DATASET_VERSION = "Cannot import a dataset without a resolved version"
ERROR_UNRESOLVED_FILE_TYPE = "Cannot import a dataset without a resolved file type"
ERROR_UNRESOLVED_DESTINATION = "Dataset destination not resolved for dataset"


def import_dataset(
    ds: InputDataset,
    file_path: Path,
    engines: Mapping[str, Engine] | None = None,
) -> ImportedDataset:
    """Load a downloaded dataset into its resolved destination: a build engine (one of
    ``engines``, by name), a DataFrame, or the file itself. A dataset with no destination
    goes into Postgres when the build has it."""
    engines = engines or {}
    assert ds.is_resolved, ERROR_UNRESOLVED_DATASET_VERSION
    assert ds.file_type, ERROR_UNRESOLVED_FILE_TYPE

    if build_engine.POSTGRES in engines and not ds.destination:
        ds.destination = InputDatasetDestination.postgres
    assert ds.destination, f"{ERROR_UNRESOLVED_DESTINATION} {ds.id}"

    match ds.destination:
        case InputDatasetDestination.postgres | InputDatasetDestination.duckdb:
            name = ds.destination.value
            assert name in engines, f"The {name} engine must be set for a {name} import"
            logger.info(f"Inserting {ds.dataset} into {name}")
            table = data_loader.load_dataset_into_engine(
                ds, name, engines[name], file_path
            )
            logger.info(f"Finished inserting {ds.dataset} into {name}")
            return ImportedDataset.from_input(ds, table)
        case InputDatasetDestination.df:
            df = utils.read_recipe_df(ds.dataset)
            return ImportedDataset.from_input(ds, df)
        case InputDatasetDestination.file:
            return ImportedDataset.from_input(ds, file_path)
        case _ as d:
            raise Exception(f"Unsupported dataset import destination: {d}")


def _cache_entries(datasets: list[InputDataset], cache_dir: Path) -> set[Path]:
    """The input cache entries a recipe's datasets are pulled to. One whose connector can't be
    looked up is left out: its pull fails with the reason, if it's pulled at all."""
    found = set()
    for ds in datasets:
        if not (ds.is_resolved and ds.source):
            continue
        try:
            found.add(input_cache.entry(cache_dir, data_loader.pull_dir(ds, cache_dir)))
        except Exception as e:
            logger.debug(f"No input cache entry for {ds.id}: {e}")
    return found


def _last_uses(datasets: list[InputDataset]) -> list[bool]:
    """Per dataset, whether it's the last of the recipe's inputs to read its pull."""
    keys = [(ds.source, ds.id, str(ds.version), ds.file_type) for ds in datasets]
    last = {k: i for i, k in enumerate(keys)}
    return [last[k] == i for i, k in enumerate(keys)]


def _pull_and_import(
    ds: InputDataset,
    cache_dir: Path,
    engines: Mapping[str, Engine],
    last_use: bool = True,
) -> ImportedDataset:
    """Pull a dataset and load it. A dataset the cache doesn't have is pulled into the run's
    own folder, and kept in the cache afterward only if it's small (input_cache.settle).
    Several inputs can read one pull (a gdb's layers): only the `last_use` settles it."""
    limit = input_cache.max_entry_bytes()
    staging = config.local_data_path_for_stage(LIFECYCLE_STAGE)
    # A `file` input is read by the build later, from the path recorded now: it can't move.
    if (
        limit is None
        or not (ds.is_resolved and ds.source)
        or ds.destination == InputDatasetDestination.file
        or staging.resolve() == cache_dir.resolve()
    ):
        file_path = data_loader.pull_dataset(ds, stage=LIFECYCLE_STAGE, root=cache_dir)
        return import_dataset(ds, file_path, engines)

    try:
        cached = input_cache.entry(cache_dir, data_loader.pull_dir(ds, cache_dir))
        staged = input_cache.entry(staging, data_loader.pull_dir(ds, staging))
    except Exception as e:
        logger.debug(f"No input cache entry for {ds.id}: {e}")
        file_path = data_loader.pull_dataset(ds, stage=LIFECYCLE_STAGE, root=cache_dir)
        return import_dataset(ds, file_path, engines)

    root = cache_dir if cached.exists() else staging
    file_path = data_loader.pull_dataset(ds, stage=LIFECYCLE_STAGE, root=root)
    imported = import_dataset(ds, file_path, engines)
    if root == staging and last_use:
        input_cache.settle(staged, cached, limit)
    return imported


def load_source_data_from_resolved_recipe(
    recipe_or_path: "plan.Recipe | Path",
    clear_pg_schema: bool = True,
    clear_duckdb_schema: bool = False,
    cache_schema: str | None = None,
    cached_entity_type: CachedEntityType | None = None,
    target_schema: str | None = None,
    _write_metadata_file: bool = True,
) -> LoadResult:
    # Accept either a Recipe model or a Path to recipe.lock.yml
    if isinstance(recipe_or_path, Path):
        recipe = plan.recipe_from_yaml(recipe_or_path)
        recipe_lock_path = recipe_or_path
    else:
        recipe = recipe_or_path
        recipe_lock_path = None  # We don't have a path if Recipe was passed directly

    assert recipe.version is not None, "Recipe version must be resolved before loading"
    build_dir = build_config.get_build_output_dir(
        recipe.product, recipe.version, build_config.uses_stage_dirs(recipe)
    )
    build_dir.mkdir(parents=True, exist_ok=True)
    # Later steps in this process (e.g. get_build_metadata) read it from the environment.
    os.environ["BUILD_ENV_OUTPUT_DIR"] = str(build_dir)

    # Write source data versions if we have a path
    if recipe_lock_path:
        plan.write_source_data_versions(recipe_file=recipe_lock_path)

    # Priority: explicit arg > BUILD_ENGINE_SCHEMA env var > build_name()
    target_schema = (
        target_schema or os.environ.get("BUILD_ENGINE_SCHEMA") or metadata.build_name()
    )
    logger.info(f"Loading source data for {recipe.name} build named {target_schema}")
    destinations = {dataset.destination for dataset in recipe.inputs.datasets}
    has_postgres = InputDatasetDestination.postgres in destinations
    engines: dict[str, Engine] = {}

    # Postgres is only connected to (and its build schema only cleared) when some input
    # loads into it; `clear_pg_schema` is ignored otherwise.
    if has_postgres:
        pg = build_engine.get(build_engine.POSTGRES, schema=target_schema)
        engines[build_engine.POSTGRES] = pg
        if clear_pg_schema:
            logger.info(f"Clearing Postgres schema {target_schema}")
            pg.clear_schema()
        else:
            logger.info(f"Keeping existing Postgres schema {target_schema}")
    else:
        logger.info("Not connecting to Postgres: no inputs load into Postgres")

    if InputDatasetDestination.duckdb in destinations:
        duckdb_path = build_engine.duckdb_path(recipe)
        duck = build_engine.get(
            build_engine.DUCKDB, schema=target_schema, path=duckdb_path
        )
        engines[build_engine.DUCKDB] = duck
        if clear_duckdb_schema:
            duck.clear_schema()
        logger.info(f"Created DuckDB database at {duckdb_path}")

    # Inputs already in the cache schema (Postgres only) are viewed or copied from it
    cache: Engine | None = None
    cache_source_versions_df = None
    if cache_schema and cached_entity_type and has_postgres:
        try:
            cache = build_engine.get(build_engine.POSTGRES, schema=cache_schema)
            cache_source_versions_df = get_source_data_versions(cache)
        except Exception:
            logger.warning(
                f"Could not fetch source data versions from cache schema {cache_schema}"
            )

    # Inputs are pulled into the shared input cache, which is pruned first.
    cache_dir = config.input_cache_dir()
    input_cache.prepare(cache_dir, _cache_entries(recipe.inputs.datasets, cache_dir))

    imported_datasets: dict[str, dict[str, ImportedDataset]] = defaultdict(dict)
    for ds, last_use in zip(
        recipe.inputs.datasets, _last_uses(recipe.inputs.datasets), strict=True
    ):
        # source_data_versions is keyed by dataset id, so a multi-layer source (one
        # id imported under several `import_as` names) reports every layer as cached
        # once any one of them is. Confirm the table is really there before using it.
        table_name = ds.import_as or ds.id
        use_cached = (
            cached_entity_type
            and ds.destination == InputDatasetDestination.postgres
            and cache is not None
            and cache_source_versions_df is not None
            and dataset_exists_in_schema(ds, cache_source_versions_df)
            and cache.table_exists(table_name)
        )
        if not use_cached:  # business as usual. Pull data and load it.
            imported_datasets[ds.id][str(ds.version)] = _pull_and_import(
                ds, cache_dir, engines, last_use
            )
        else:
            assert cache is not None
            pg = engines[build_engine.POSTGRES]
            logger.info(
                f"Dataset {ds.dataset} version {ds.version} exists in schema {cache_schema}"
            )
            imported_datasets[ds.id][str(ds.version)] = ImportedDataset.from_input(
                ds, table_name
            )
            if cached_entity_type == CachedEntityType.view:
                pg.execute_query(
                    f"CREATE VIEW {pg.relation(table_name)} AS "
                    f"SELECT * FROM {cache.relation(table_name)}"
                )
                logger.info(
                    f"Created a view of {cache_schema}.{table_name} -> {target_schema}.{table_name}"
                )
            else:
                pg.execute_query(
                    f"CREATE TABLE {pg.relation(table_name)} AS "
                    f"SELECT * FROM {cache.relation(table_name)}"
                )
                logger.info(
                    f"Copied {cache_schema}.{table_name} -> {target_schema}.{table_name}"
                )

    if has_postgres and recipe_lock_path:
        engines[build_engine.POSTGRES].create_table_from_csv(
            recipe_lock_path.parent / "source_data_versions.csv"
        )
    load_result = LoadResult(
        name=recipe.name, build_name=target_schema, datasets=imported_datasets
    )
    if (
        _write_metadata_file and recipe_lock_path
    ):  # mostly an override for test cases, so we don't have build files lying around afterward
        metadata.write_build_metadata(
            recipe, recipe_lock_path.parent, load_result=load_result
        )

    return load_result


def load_single_dataset_from_resolved_recipe(
    recipe_or_path: "plan.Recipe | Path",
    dataset_id: str,
    import_as: str | None = None,
    clear_pg_schema: bool = False,
    clear_duckdb_schema: bool = False,
    target_schema: str | None = None,
) -> LoadResult:
    """Load one dataset from a resolved recipe, skipping every other input.

    For adding a newly-added recipe input to a build directory already loaded by a
    prior `load_source_data_from_resolved_recipe` run, without re-pulling and
    re-importing datasets that are already there. `import_as` disambiguates when a
    dataset id is imported multiple times under different names (e.g. a shapefile
    source split into points/poly layers).
    """
    if isinstance(recipe_or_path, Path):
        recipe = plan.recipe_from_yaml(recipe_or_path)
    else:
        recipe = recipe_or_path

    matches = [
        ds
        for ds in recipe.inputs.datasets
        if ds.id == dataset_id and (import_as is None or ds.import_as == import_as)
    ]
    if not matches:
        disambiguator = f" and import_as '{import_as}'" if import_as else ""
        raise ValueError(
            f"No dataset with id '{dataset_id}'{disambiguator} found in recipe '{recipe.name}'"
        )

    subset_recipe = recipe.model_copy(
        update={"inputs": recipe.inputs.model_copy(update={"datasets": matches})}
    )

    return load_source_data_from_resolved_recipe(
        subset_recipe,
        clear_pg_schema=clear_pg_schema,
        clear_duckdb_schema=clear_duckdb_schema,
        target_schema=target_schema,
        _write_metadata_file=False,
    )


def dataset_exists_in_schema(
    ds: InputDataset, source_versions_df: pd.DataFrame
) -> bool:
    """Check if a dataset with specific version exists in the source_data_versions DataFrame."""
    try:
        logger.info(
            f"Checking if dataset {ds.id} version {ds.version} file-type {ds.file_type} exists in cache"
        )
        # Check if this dataset id and version combination exists
        matching_datasets = source_versions_df[
            (source_versions_df["schema_name"] == ds.id)
            & (source_versions_df["v"] == ds.version)
            & (source_versions_df["file_type"] == ds.file_type)
        ]
        return len(matching_datasets) > 0
    except Exception:
        return False


def get_source_data_versions(engine: Engine) -> pd.DataFrame:
    """The source data versions table in an engine's schema.

    Returns DataFrame with columns: schema_name, v, file_type
    """
    return engine.query_to_df(
        f"SELECT * FROM {engine.relation('source_data_versions')}"
    )


def get_imported_df(
    load_result: LoadResult, ds_id: str, version: str = ""
) -> pd.DataFrame:
    assert ds_id in load_result.datasets, (
        f"No dataset of name {ds_id} imported in build {load_result.build_name} of {load_result.name}"
    )
    dataset = load_result.datasets[ds_id][
        version or load_result.get_latest_version_str(ds_id)
    ]

    match dataset.destination_type:
        case "df":
            return dataset.destination  # type: ignore
        case "postgres":
            engine = build_engine.get(
                build_engine.POSTGRES, schema=load_result.build_name
            )
            return engine.read_table_df(dataset.destination)  # type: ignore
        case "file":
            path = Path(dataset.destination)  # type: ignore
            if path.suffix == ".csv":
                return pd.read_csv(path)
            elif path.suffix == ".parquet":
                return pd.read_parquet(path)
            else:
                raise Exception(
                    f"File {path} cannot be simply read by pandas, use 'load.get_imported_file' instead."
                )
        case _ as d:
            raise Exception(f"Unknown type of imported dataset {ds_id}: {type(d)}")


def get_imported_filepath(
    load_result: LoadResult, ds_id: str, version: str = ""
) -> Path | str:
    assert ds_id in load_result.datasets, (
        f"No dataset of name {ds_id} imported in build {load_result.build_name} of {load_result.name}"
    )
    version = version or list(load_result.datasets[ds_id].keys())[-1]
    ds = load_result.datasets[ds_id][version]
    if ds.destination_type == "file":
        return Path(str(ds.destination))
    elif ds.destination_type == "pg":
        return f"Postgres table {str(ds.destination)}"
    else:
        raise Exception(
            f"Cannot get imported file of dataset '{ds_id}' because it is of format '{format}'"
        )


def get_imported_file(load_result: LoadResult, ds_id: str):  # -> TextIOWrapper:
    return open(get_imported_filepath(load_result, ds_id))


def get_build_metadata(project_path: Path) -> BuildMetadata:
    """Load build metadata from build_metadata.json.

    Args:
        project_path: Path to the product directory (unused, kept for compatibility)

    Returns:
        BuildMetadata model

    Reads from: BUILD_ENV_OUTPUT_DIR/build_metadata.json
    """
    if "BUILD_ENV_OUTPUT_DIR" not in os.environ:
        raise ValueError(
            "BUILD_ENV_OUTPUT_DIR environment variable must be set to load build metadata"
        )

    metadata_path = Path(os.environ["BUILD_ENV_OUTPUT_DIR"]) / "build_metadata.json"

    with open(metadata_path) as f:
        return BuildMetadata(**yaml.safe_load(f))


app = typer.Typer(add_completion=False)


@app.command("load")
def _cli_wrapper_load(
    recipe_lock_path: Path = typer.Option(
        None,
        "--recipe-path",
        "-r",
        help="Path of recipe lock file to use",
    ),
    clear_pg_schema: bool = typer.Option(
        True,
        "--clear-schema",
        "-x",
        help="Clear the Postgres build schema? Only applies when some input loads into Postgres",
    ),
    clear_duckdb_schema: bool = typer.Option(
        False,
        "--clear-duckdb-schema",
        help="Drop and recreate the DuckDB build schema before loading? Off by "
        "default since it's destructive; use this for a true clean-slate build "
        "(e.g. to catch a dbt seed/model that only exists because a prior build "
        "left it behind in a reused build directory).",
    ),
    cache_schema: str = typer.Option(
        None,
        "--cache-schema",
        "-c",
        help="Schema name to use for caching existing datasets",
    ),
    cached_entity_type: CachedEntityType = typer.Option(
        None,
        "--cached-entity-type",
        "-t",
        help="How to cache datasets: 'view' creates views (read-only), 'copy' creates table copies (modifiable)",
    ),
):
    recipe_lock_path = recipe_lock_path or (
        Path(plan.DEFAULT_RECIPE).parent / "recipe.lock.yml"
    )
    load_source_data_from_resolved_recipe(
        recipe_lock_path,
        clear_pg_schema=clear_pg_schema,
        clear_duckdb_schema=clear_duckdb_schema,
        cache_schema=cache_schema,
        cached_entity_type=cached_entity_type,
    )


@app.command("dataset")
def _cli_wrapper_load_single_dataset(
    dataset_id: str = typer.Argument(
        help="Id of the dataset to load, as it appears in the recipe"
    ),
    recipe_lock_path: Path = typer.Option(
        None,
        "--recipe-path",
        "-r",
        help="Path of recipe lock file to use",
    ),
    import_as: str = typer.Option(
        None,
        "--import-as",
        help="Disambiguate when the dataset id appears more than once under different import_as names",
    ),
    clear_pg_schema: bool = typer.Option(
        False,
        "--clear-schema",
        "-x",
        help="Clear the build schema first? (postgres only)",
    ),
    clear_duckdb_schema: bool = typer.Option(
        False,
        "--clear-duckdb-schema",
        help="Drop and recreate the DuckDB build schema before loading? Off by default "
        "- defeats the point of loading a single dataset, since it would wipe out "
        "every other table already in the schema.",
    ),
):
    recipe_lock_path = recipe_lock_path or (
        Path(plan.DEFAULT_RECIPE).parent / "recipe.lock.yml"
    )
    load_single_dataset_from_resolved_recipe(
        recipe_lock_path,
        dataset_id,
        import_as=import_as,
        clear_pg_schema=clear_pg_schema,
        clear_duckdb_schema=clear_duckdb_schema,
    )


if __name__ == "__main__":
    app()

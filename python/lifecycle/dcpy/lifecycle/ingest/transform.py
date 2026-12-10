import json
import textwrap
from datetime import datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Literal

import geopandas as gpd
import pandas as pd

from dcpy.connectors.ingest_datastore import DatasetType
from dcpy.geospatial import data, transform
from dcpy.geospatial import parquet as geoparquet
from dcpy.lifecycle.ingest.connectors import get_processed_datastore_connector
from dcpy.lifecycle.ingest.models import (
    Column,
    ProcessingResult,
    ProcessingStep,
    ProcessingSummary,
)
from dcpy.utils import formats as file
from dcpy.utils.logging import logger

OUTPUT_GEOM_COLUMN = "geom"


def determine_processing_steps(
    steps: list[ProcessingStep],
    *,
    target_crs: str | None = None,
    mode: str | None = None,
) -> list[ProcessingStep]:
    # TODO default steps like this should probably be configuration
    step_names = {p.name for p in steps}

    if target_crs and "reproject" not in step_names:
        reprojection = ProcessingStep(name="reproject", args={"target_crs": target_crs})
        steps = [reprojection] + steps

    if mode:
        modes = {s.mode for s in steps}
        if mode not in modes:
            raise ValueError(f"mode '{mode}' is not present in template")

    steps = [s for s in steps if s.mode is None or s.mode == mode]

    return steps


def make_generic_change_stats(
    before: pd.DataFrame, after: pd.DataFrame, *, name: str, description: str
) -> ProcessingSummary:
    """Generate a ProcessingSummary by comparing two dataframes before and after processing."""
    initial_columns = set(before.columns)
    final_columns = set(after.columns)

    rows_added = len(after) - len(before)

    return ProcessingSummary(
        name=name,
        description=description,
        data_modifications={"rows_added": rows_added}
        if rows_added > 0
        else {"rows_removed": abs(rows_added)},
        column_modifications={
            "added": list(final_columns - initial_columns),
            "removed": list(initial_columns - final_columns),
        },
    )


def to_parquet(
    file_format: file.Format,
    local_data_path: Path,
    dir: Path,
    output_filename: str = "init.parquet",
) -> None:
    """
    Transforms raw data into a parquet file format and saves it locally.

    This function first checks for the presence of raw data locally at the specified `local_data_path`.
    The raw data is then read into a GeoDataFrame and saved as a parquet file.

    The transformation process varies depending on the format of the raw data, which can be in .shp, .gdb,
    .csv or zipped format. For csv files, if geometry is present, it is converted into a GeoSeries before creating
    the GeoDataFrame.

    Parameters:
        file_format_config (file.Format): Config object containing geometry info.
        local_data_path (Path): Path to the local data file.
        dir (Path): Directory to use for output file.
        output_filename (str): Output file name.

    Raises:
        AssertionError: `local_data_path` does not point to a valid file or directory.
        AssertionError: If `geom_column` is present in yaml definition but not in the dataset.
    """

    # create new dir for output parquet file if doesn't exist
    dir.mkdir(parents=True, exist_ok=True)
    output_file_path = dir / output_filename

    assert local_data_path.is_file() or local_data_path.is_dir(), (
        "Local path should be a valid file or directory"
    )
    logger.info(f"Converting {local_data_path.name} to {output_filename}")

    gdf = data.read_data_to_df(file_format, local_data_path)

    if isinstance(gdf, gpd.GeoDataFrame):
        # rename geom column to "geom" regardless of input data type
        if gdf.geometry.name != OUTPUT_GEOM_COLUMN:
            gdf.rename_geometry(OUTPUT_GEOM_COLUMN, inplace=True)
        gdf[OUTPUT_GEOM_COLUMN] = gdf.make_valid()

    gdf.to_parquet(output_file_path, index=False)


class ProcessingFunctions:
    """
    This class is very much a first pass at something that would support the validate/run_processing_steps functions
    This should/will be iterated on when implementing actual processing steps for chosen definitions
    """

    def __init__(self, dataset_id: str):
        self.dataset_id = dataset_id
        self._REPROJECTION_DESCRIPTION_PREFIX = "Reprojected geometries"
        self._REPROJECTION_NOT_REQUIRED_DESCRIPTION = (
            "No reprojection required, as source and target crs are the same."
        )
        self._SORTED_BY_COLUMNS_DESCRIPTION_PREFIX = "Sorted by columns"

    def reproject(self, df: gpd.GeoDataFrame, target_crs: str) -> ProcessingResult:
        starting_crs = df.crs.to_string()
        needs_reproject = starting_crs != target_crs
        result = (
            transform.reproject_gdf(df, target_crs=target_crs)
            if needs_reproject
            else df
        )
        return ProcessingResult(
            df=result,
            summary=ProcessingSummary(
                name="reproject",
                # This should maybe just be a column_modification. We'd probably want the column name though.
                data_modifications={"rows_updated": len(df)} if needs_reproject else {},
                description=f"{self._REPROJECTION_DESCRIPTION_PREFIX} from {starting_crs} to {target_crs}"
                if needs_reproject
                else self._REPROJECTION_NOT_REQUIRED_DESCRIPTION,
            ),
        )

    def sort(self, df: pd.DataFrame, by: list[str], ascending=True) -> ProcessingResult:
        sorted = df.sort_values(by=by, ascending=ascending).reset_index(drop=True)
        summary = make_generic_change_stats(
            df,
            sorted,
            name="sort",
            description=f"{self._SORTED_BY_COLUMNS_DESCRIPTION_PREFIX}: {', '.join(by)}",
        )
        summary.data_modifications["rows_updated"] = (
            len(df) if not sorted.equals(df) else 0
        )
        return ProcessingResult(df=sorted, summary=summary)

    def filter_rows(
        self,
        df: pd.DataFrame,
        type: Literal["equals", "contains"],
        column_name: str | int,
        val: str | int,
    ) -> ProcessingResult:
        if type == "contains":
            filter = df[column_name].str.contains(str(val))
        else:
            filter = df[column_name] == val
        filtered = df[filter].reset_index(drop=True)
        return ProcessingResult(
            df=filtered,
            summary=ProcessingSummary(
                name="filter_rows",
                description="Filtered Rows",
                data_modifications={"rows_removed": len(df) - len(filtered)},
            ),
        )

    def filter_columns(
        self,
        df: pd.DataFrame,
        columns: list[str],
        mode: Literal["keep", "drop"] = "keep",
    ) -> ProcessingResult:
        filtered = df[columns] if mode == "keep" else df.drop(columns, axis=1)
        return ProcessingResult(
            df=filtered,
            summary=ProcessingSummary(
                name="filter_columns",
                description="filtered columns",
                column_modifications={
                    "dropped": set(df.columns) - set(filtered.columns)
                },
            ),
        )

    def rename_columns(
        self, df: pd.DataFrame, drop_others=False, **kwargs
    ) -> ProcessingResult:
        assert "map" in kwargs, "map must be supplied to rename_columns"
        # copy so the geometry-column handling below (which pops the matched key,
        # since it's renamed via rename_geometry instead of .rename()) doesn't mutate
        # the caller's map or the "renamed"/drop_others column list derived from it
        col_map: dict[str, str] = dict(
            kwargs["map"]
        )  # doing this to avoid shadowing the builtin `map` fn
        full_col_map = dict(col_map)
        renamed = df.copy()
        if isinstance(renamed, gpd.GeoDataFrame) and renamed.geometry.name in col_map:
            renamed.rename_geometry(col_map.pop(renamed.geometry.name), inplace=True)
        renamed = renamed.rename(columns=col_map, errors="raise")
        removed_cols = []
        if drop_others:
            renamed = renamed[list(full_col_map.values())]
            removed_cols = [
                col
                for col in (set(df.columns) - set(renamed.columns))
                if col not in full_col_map
            ]
        return ProcessingResult(
            df=renamed,
            summary=ProcessingSummary(
                name="rename_columns",
                description="Renamed columns",
                column_modifications={"renamed": full_col_map, "removed": removed_cols},
            ),
        )

    def clean_column_names(
        self,
        df: pd.DataFrame,
        *,
        replace: dict[str, str] | None = None,
        lower: bool = False,
        strip: bool = False,
    ) -> ProcessingResult:
        cleaned = df.copy()
        replace = replace or {}
        columns = list(cleaned.columns)
        if strip:
            columns = [c.strip() for c in columns]
        for pattern in replace:
            columns = [c.replace(pattern, replace[pattern]) for c in columns]
        if lower:
            columns = [c.lower() for c in columns]
        cleaned.columns = pd.Index(columns)
        renamed_cols = {old: new for old, new in zip(df.columns, columns) if old != new}
        return ProcessingResult(
            df=cleaned,
            summary=ProcessingSummary(
                name="clean_column_names",
                description="Cleaned column names",
                column_modifications={"renamed": renamed_cols},
            ),
        )

    def update_column(
        self,
        df: pd.DataFrame,
        column_name: str,
        val: str | int | None,
    ) -> ProcessingResult:
        updated = df.copy()
        updated[column_name] = val
        return ProcessingResult(
            df=updated,
            summary=ProcessingSummary(
                name="update_column",
                description=f"Updated column '{column_name}' with value '{val}'",
                data_modifications={
                    "rows_updated": len(df)
                },  # assume we modified all rows
            ),
        )

    def _read_previous(self, version: str) -> pd.DataFrame:
        """A version of this dataset (parquet, else csv) from ingest's processed archive."""
        archive = get_processed_datastore_connector()
        file_type = archive.get_preferred_file_type(
            self.dataset_id, version, [DatasetType.parquet, DatasetType.csv]
        )
        with TemporaryDirectory() as tmp_dir:
            path = archive.pull_versioned(
                self.dataset_id, version, Path(tmp_dir), file_type=file_type
            )["path"]
            if file_type == DatasetType.parquet:
                return pd.read_parquet(path)
            return pd.read_csv(path)

    def append_prev(
        self, df: pd.DataFrame, version: str = "latest"
    ) -> ProcessingResult:
        prev_df = self._read_previous(version)
        appended = pd.concat((prev_df, df))
        appended = appended.reset_index(drop=True)
        summary = ProcessingSummary(
            name="append_prev",
            description=f"Appended rows from previous version: {version}",
            custom={"previous_version": version},
            data_modifications={"added": len(prev_df)},
        )
        return ProcessingResult(df=appended, summary=summary)

    def upsert_column_of_previous_version(
        self,
        df: pd.DataFrame,
        key: list[str],
        version: str = "latest",
        insert_behavior: Literal["allow", "ignore", "error"] = "allow",
        missing_key_behavior: Literal["null", "coalesce", "error"] = "error",
    ) -> ProcessingResult:
        assert key, "Must provide non-empty list of columns to be used as keys"
        prev_df = self._read_previous(version)
        df_initial_cols = set(df.columns)
        df = data.upsert_df_columns(
            prev_df,
            df,
            key=key,
            insert_behavior=insert_behavior,
            missing_key_behavior=missing_key_behavior,
        )
        summary = ProcessingSummary(
            name="upsert_column_of_previous_version",
            description="Appended rows",
            custom={
                "previous_version": version,
            },
            column_modifications={
                "added": sorted(list(set(prev_df.columns) - df_initial_cols))
            },
        )
        return ProcessingResult(df=df, summary=summary)

    def deduplicate(
        self,
        df: pd.DataFrame,
        sort_columns: list[str] | None = None,
        sort_ascending: bool = True,
        by: list[str] | None = None,
    ) -> ProcessingResult:
        deduped = df.copy()
        if sort_columns:
            deduped = deduped.sort_values(by=sort_columns, ascending=sort_ascending)
        deduped = deduped.drop_duplicates(by).reset_index(drop=True)
        summary = ProcessingSummary(
            name="deduplicate",
            description="Removed duplicates",
            data_modifications={"rows_removed": len(df) - len(deduped)},
        )
        return ProcessingResult(df=deduped, summary=summary)

    def drop_columns(
        self, df: pd.DataFrame, columns: list[str | int]
    ) -> ProcessingResult:
        columns = [df.columns[i] if isinstance(i, int) else i for i in columns]
        result = df.drop(columns, axis=1)
        summary = ProcessingSummary(
            name="drop_columns",
            description="Dropped columns",
            column_modifications={"dropped": columns},
        )
        return ProcessingResult(df=result, summary=summary)

    def strip_columns(
        self, df: pd.DataFrame, cols: list[str] | None = None
    ) -> ProcessingResult:
        stripped = df.copy()
        modifications = {}
        for col in cols or [
            c for c in df.columns if pd.api.types.is_string_dtype(df[c])
        ]:
            stripped[col] = stripped[col].str.strip()
            modifications[col] = len(stripped[col].compare(df[col]))
        return ProcessingResult(
            df=stripped,
            summary=ProcessingSummary(
                name="strip_columns",
                description="Stripped Whitespace",
                data_modifications={"by_column": modifications},
            ),
        )

    def coerce_column_types(
        self,
        df: pd.DataFrame,
        column_types: dict[
            str, Literal["numeric", "integer", "bigint", "string", "date", "datetime"]
        ],
        errors: Literal["raise", "coerce"] = "raise",
    ) -> ProcessingResult:
        def to_str(obj):
            if isinstance(obj, int):
                return str(obj)
            elif isinstance(obj, float) and obj.is_integer():
                return str(int(obj))
            elif pd.isna(obj):
                return None
            else:
                return str(obj)

        result = df.copy()
        for column in column_types:
            match column_types[column]:
                case "numeric":
                    result[column] = pd.to_numeric(result[column], errors=errors)
                case "integer" | "bigint" as t:
                    mapping = {"integer": "Int32", "bigint": "Int64"}
                    result[column] = pd.array(result[column], dtype=mapping[t])  # type: ignore
                case "string":
                    # TODO: consider using .astype("string"), to avoid these columns having dtype `object`
                    result[column] = result[column].apply(to_str)
                case "date":
                    result[column] = pd.to_datetime(
                        result[column], errors=errors
                    ).dt.date
                    result[column] = result[column].replace(pd.NaT, None)  # type: ignore
                case "datetime":
                    result[column] = pd.to_datetime(result[column], errors=errors)
                    result[column] = result[column].replace(pd.NaT, None)  # type: ignore

        # Compare dtype string reprs, not dtype objects: elementwise comparison
        # of a Series of numpy dtype objects raises under numpy 2.5+.
        modified_cols = (
            df.dtypes.astype(str).sort_index() != result.dtypes.astype(str).sort_index()
        )
        modified = modified_cols.loc[modified_cols].keys()

        return ProcessingResult(
            df=result,
            summary=ProcessingSummary(
                name="coerce_column_types",
                description="Coerced Column Types",
                column_modifications={
                    "modified": {
                        c: {"from": str(df[c].dtype), "to": str(result[c].dtype)}
                        for c in modified
                    }
                },  # TODO: evaluate if this is performant
            ),
        )

    # TODO
    def multi(self, df: gpd.GeoDataFrame) -> ProcessingResult:
        multi_gdf = df.copy()
        multi_gdf.set_geometry(
            gpd.GeoSeries([transform.multi(feature) for feature in multi_gdf.geometry]),
            inplace=True,
        )
        summary = make_generic_change_stats(
            df, multi_gdf, description="Converted geometries", name="multi"
        )
        return ProcessingResult(df=multi_gdf, summary=summary)

    def groupby(
        self,
        df: pd.DataFrame,
        by: str | list[str],
        agg: str | list | dict,
    ) -> ProcessingResult:
        grouped = df.groupby(by, as_index=False).agg(agg)
        summary = make_generic_change_stats(
            df, grouped, description="Grouped and aggregated", name="group_by"
        )
        return ProcessingResult(df=grouped, summary=summary)

    def pd_df_func(
        self,
        df: pd.DataFrame,
        function_name: str,
        *,
        geo: bool = False,  # only used for validation
        **kwargs,
    ) -> ProcessingResult:
        if geo and not isinstance(df, gpd.GeoDataFrame):
            raise TypeError(
                "GeoDataFrame processing function specified for non-geo df. Ensure that gdf is read in properly"
            )
        transformed = df.copy()
        parts = function_name.split(".")
        func = transformed
        for part in parts:
            func = func.__getattribute__(part)

        transformed = func(**kwargs)  # type: ignore
        summary = make_generic_change_stats(
            df,
            transformed,
            description=f"Applied {function_name}",
            name="pd_df_func",
        )
        return ProcessingResult(df=transformed, summary=summary)

    def pd_series_func(
        self,
        df: pd.DataFrame,
        column_name: str,
        function_name: str,
        output_column_name: str | None = None,
        geo: bool = False,  # only used for validation
        **kwargs,
    ) -> ProcessingResult:
        r"""
        Operates on a given column using a given pandas Series function and supplied kwargs

        Example yml which defines a call:
        - name: pd_series_func
          args:
            column_name: jobnum
            function_name: str.replace
            pat: -[a-zA-Z\\d]1$
            repl: ""
            regex: True

        Which has the effect of
        `df["jobnum"] = df["jobnum"].str.replace("-[a-zA-Z\\d]1$", "", regex=True)`

        "function_name" must be a valid function of a pd.Series. This is validated
        kwargs are validated by name only, as annotations for these functions are quite messy

        function is called on "column_name" of df
        output of function is assigned to "column_name" (overwriting) unless 'output_column_name' if provided
        """
        if geo and not isinstance(df, gpd.GeoDataFrame):
            raise TypeError(
                "GeoSeries processing function specified for non-geo df. Specify pd Series function instead, or ensure that gdf is read in properly"
            )
        transformed = df.copy()
        parts = function_name.split(".")
        func = transformed[column_name]
        for part in parts:
            func = func.__getattribute__(part)

        transformed[output_column_name or column_name] = func(**kwargs)  # type: ignore
        summary = make_generic_change_stats(
            df,
            transformed,
            description=f"Applied {function_name} to column {column_name}",
            name="pd_series_func",
        )
        return ProcessingResult(df=transformed, summary=summary)

    def convert_to_geometry(
        self,
        df: pd.DataFrame,
        # either column or x and y. A little unsafe but this is a rare case
        geom_column: str | dict,
        output_geom_column: str = OUTPUT_GEOM_COLUMN,
        crs: str = "EPSG:4326",
    ) -> ProcessingResult:
        """
        Note - in general, if x and y are in the source data as separate columns,
        it's preferred to read them as geom as part of reading in the file. However,
        if x/y are populated during course of preprocessing, this function is
        appropriate to use
        """
        geometry = file.Geometry(
            geom_column=(
                geom_column
                if isinstance(geom_column, str)
                else file.Geometry.PointColumns(**geom_column)
            ),
            crs=crs,
        )
        gdf = transform.df_to_gdf(df, geometry)

        if gdf.geometry.name != OUTPUT_GEOM_COLUMN:
            gdf.rename_geometry(OUTPUT_GEOM_COLUMN, inplace=True)

        summary = ProcessingSummary(
            name="df_to_gdf",
            description="Converted text or x/y columns to geom",
            custom={
                "geom_source_column(s)": geometry,
                "rows_with_geom": int(gdf.geometry.notna().sum()),
                "total_rows": len(df),
            },
        )
        return ProcessingResult(df=gdf, summary=summary)

    def geocode_bbl(
        self,
        df: pd.DataFrame,
        # boro_column: str = "boro",
        # block_column: str = "block",
        # lot_column: str = "lot",
    ) -> ProcessingResult:
        from dcpy.geosupport import pluto as geosupport_pluto

        transformed = geosupport_pluto.geocode_df_bbl(df)
        summary = ProcessingSummary(
            name="geocode_bbl",
            description="Geocoded with function BL",
            column_modifications={
                "added": sorted(list(set(transformed.columns) - set(df.columns)))
            },
            custom={
                "rows_geocoded": int(transformed["latitude"].notna().sum()),
                "total_rows": len(transformed),
                "geosupport_version": geosupport_pluto.geosupport_version(),
            },
        )
        return ProcessingResult(df=transformed, summary=summary)

    def geocode_bin(
        self,
        df: pd.DataFrame,
    ) -> ProcessingResult:
        from dcpy.geosupport import pluto as geosupport_pluto

        transformed = geosupport_pluto.geocode_df_bin(df)
        summary = ProcessingSummary(
            name="geocode_bin",
            description="Geocoded with function BN",
            column_modifications={
                "added": sorted(list(set(transformed.columns) - set(df.columns)))
            },
            custom={
                "rows_geocoded": sum(transformed["bbl"] != ""),
                "total_rows": len(transformed),
            },
        )
        return ProcessingResult(df=transformed, summary=summary)

    def geocode_address(
        self,
        df: pd.DataFrame,
        address_column: str = "address1",
        zip_column: str = "zip5",
        output_prefix: str = "geosupport_",
    ) -> ProcessingResult:
        """Geocodes a street address + zip column via Geosupport functions 1A/1E,
        appending the resulting columns (bbl, cd, council, census tract, borough,
        lat/long, grc, ...) rather than replacing df, since (unlike geocode_bbl /
        geocode_bin) the input isn't already reduced to just the geocoding inputs.
        Output columns are prefixed to avoid colliding with source columns of the
        same name (e.g. a source "latitude"/"longitude" already on df).
        """
        from dcpy.geosupport import pluto as geosupport_pluto

        geocoded = geosupport_pluto.geocode_df_address(
            df, address_column=address_column, zip_column=zip_column
        ).add_prefix(output_prefix)
        transformed = pd.concat(
            [df.reset_index(drop=True), geocoded.reset_index(drop=True)], axis=1
        )
        summary = ProcessingSummary(
            name="geocode_address",
            description="Geocoded with function 1A/1E",
            column_modifications={"added": sorted(geocoded.columns.tolist())},
            custom={
                "rows_geocoded": int(
                    transformed[f"{output_prefix}grc"].isin(["00", "01"]).sum()
                ),
                "total_rows": len(transformed),
                "geosupport_version": geosupport_pluto.geosupport_version(),
            },
        )
        return ProcessingResult(df=transformed, summary=summary)

    def python_script(
        self,
        df: pd.DataFrame,
        module: str,
        function: str,
        **kwargs,
    ) -> ProcessingResult:
        """
        Execute a custom Python function on the DataFrame.

        Args:
            df: Input DataFrame (pd.DataFrame or gpd.GeoDataFrame)
            module: Fully qualified module path (e.g., "products.edde.scripts.my_script")
            function: Function name to call (e.g., "my_geocoding_fn")
            **kwargs: Additional keyword arguments to pass to the function

        Returns:
            ProcessingResult with transformed DataFrame

        Example YAML:
            - name: python_script
              args:
                module: products.edde.scripts.my_script
                function: my_geocoding_fn
                api_key: "xxx"  # Optional additional args
        """
        import importlib
        import inspect

        # Import the module
        try:
            mod = importlib.import_module(module)
        except ModuleNotFoundError as e:
            raise ValueError(f"Module '{module}' not found: {e}") from e

        # Get the function
        if not hasattr(mod, function):
            raise ValueError(f"Function '{function}' not found in module '{module}'")

        fn = getattr(mod, function)

        # Check that it's callable
        if not callable(fn):
            raise ValueError(f"'{function}' in module '{module}' is not callable")

        # Check function signature return type hint (if available)
        sig = inspect.signature(fn)
        if sig.return_annotation != inspect.Signature.empty:
            # Check if return type is DataFrame or GeoDataFrame
            return_type_str = str(sig.return_annotation)
            if (
                "DataFrame" not in return_type_str
                and "GeoDataFrame" not in return_type_str
            ):
                raise ValueError(
                    f"Function '{function}' return type hint is '{sig.return_annotation}', "
                    f"expected pd.DataFrame or gpd.GeoDataFrame"
                )

        # Store original type to preserve it
        is_geodataframe = isinstance(df, gpd.GeoDataFrame)
        original_crs = df.crs if is_geodataframe else None
        original_geom_col = df.geometry.name if is_geodataframe else None

        # Execute the function with DataFrame and any additional kwargs
        result_df = fn(df, **kwargs)

        # Validate return type at runtime
        if not isinstance(result_df, pd.DataFrame):
            raise ValueError(
                f"Function '{function}' must return a pd.DataFrame or gpd.GeoDataFrame, "
                f"got {type(result_df)}"
            )

        # Preserve GeoDataFrame type if input was GeoDataFrame
        if is_geodataframe and not isinstance(result_df, gpd.GeoDataFrame):
            # Check if result has the original geometry column
            if original_geom_col and original_geom_col in result_df.columns:
                result_df = gpd.GeoDataFrame(
                    result_df, geometry=original_geom_col, crs=original_crs
                )
                logger.info(
                    f"Converted result back to GeoDataFrame (geometry column: {original_geom_col}, CRS: {original_crs})"
                )
            elif "geometry" in result_df.columns:
                result_df = gpd.GeoDataFrame(
                    result_df, geometry="geometry", crs=original_crs
                )
                logger.info(
                    f"Converted result back to GeoDataFrame (geometry column: geometry, CRS: {original_crs})"
                )

        return ProcessingResult(
            df=result_df,
            summary=ProcessingSummary(
                name="python_script",
                description=f"Executed {module}.{function}",
                data_modifications={
                    "rows_before": len(df),
                    "rows_after": len(result_df),
                    "columns_before": len(df.columns),
                    "columns_after": len(result_df.columns),
                },
                custom={
                    "module": module,
                    "function": function,
                    "kwargs": kwargs,
                },
            ),
        )


def validate_columns(df: pd.DataFrame, columns: list[Column]) -> None:
    """
    For now, simply validates that expected columns exists
    Does not validate data_type or other data checks
    """
    missing_columns = [c.id for c in columns if c.id not in df.columns]
    if missing_columns:
        raise ValueError(
            f"Columns {missing_columns} defined in definition but not found in processed dataset.\n Existing columns: {list(df.columns)}"
        )


def process(
    dataset_id: str,
    processing_steps: list[ProcessingStep],
    expected_columns: list[Column],
    input_path: Path,
    output_path: Path,
    output_csv: bool = False,
) -> list[ProcessingSummary]:
    """Validates and runs processing steps defined in config object"""
    logger.info(f"Processing {input_path.name} to {output_path.name}")
    df = geoparquet.read_df(input_path)
    # Checked before processing too: an empty source has no columns to rename or cast,
    # so a step would otherwise fail with an error that hides the cause.
    if df.empty:
        raise ValueError(
            f"Source data for '{dataset_id}' has no rows. Refusing to archive it."
        )
    processor = ProcessingFunctions(dataset_id)

    logger.info("Running processing steps")
    summaries = []
    for step in processing_steps:
        step_callable = getattr(processor, step.name)
        logger.info(f"Running processing step '{step.name}'")
        start_time = datetime.now()
        result = step_callable(df, **step.args)
        end_time = datetime.now()
        elapsed_seconds = (end_time - start_time).total_seconds()

        df = result.df

        # Add timing information to the summary
        result.summary.start_time = start_time.isoformat()
        result.summary.end_time = end_time.isoformat()
        result.summary.elapsed_seconds = elapsed_seconds

        logger.info(f"Processing step '{step.name}' results summary:")
        logger.info(
            f"{textwrap.indent(json.dumps(result.summary.model_dump(mode='json'), indent=4), '    ')}"
        )
        summaries.append(result.summary)

    validate_columns(df, expected_columns)

    # An empty archive would replace `latest` and quietly empty every build that reads it.
    if df.empty:
        raise ValueError(
            f"Processed dataset '{dataset_id}' has no rows. Refusing to archive it."
        )

    if output_csv:
        df.to_csv(output_path.parent / f"{dataset_id}.csv")

    df.to_parquet(output_path)

    return summaries

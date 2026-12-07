import geopandas as gpd
import numpy as np
import pandas as pd
import pyproj
import shapely

from dcpy.data import models as comparison
from dcpy.utils import postgres
from dcpy.utils.logging import logger

XY_RESOLUTION_METERS = 0.0001
XY_RESOLUTION_DEGREES = 1e-9
"""Esri's default coordinate resolution grids, for projected and geographic CRSs.

Geodatabases snap every coordinate to this grid, so an edit moves a vertex by at least
one grid step. Anything smaller is noise, e.g. from server-side reprojection.
https://doc.esri.com/en/arcgis-pro/latest/help/data/geodatabases/overview/the-properties-of-a-spatial-reference.html
"""


def coordinate_tolerance(crs: pyproj.CRS | None) -> float:
    """
    How far apart two coordinates in `crs` can be and still count as the same: half
    of Esri's default resolution, in the CRS's units.

    Half a step rather than a full one, so a one-step edit is still caught after
    reprojection scales it slightly. Without a CRS there's no unit to convert to, so
    coordinates have to match exactly.
    """
    if crs is None:
        return 0.0
    if crs.is_geographic:
        return XY_RESOLUTION_DEGREES / 2
    meters_per_unit = crs.axis_info[0].unit_conversion_factor
    return XY_RESOLUTION_METERS / meters_per_unit / 2


def geometries_match(left: gpd.GeoSeries, right: gpd.GeoSeries) -> bool:
    """
    Whether two geometry series are equal, allowing coordinates to differ by less than
    the source could store (see `coordinate_tolerance`).

    Structure must match exactly - CRS, null placement, geometry type, dimensionality,
    and vertex count and order. Sources that reproject server-side (ArcGIS feature
    servers) are not bit-stable between requests, and without a tolerance an unchanged
    layer reads as edited.
    """
    if len(left) != len(right) or left.crs != right.crs:
        return False

    left_geoms, right_geoms = left.to_numpy(), right.to_numpy()
    # A type id doesn't carry dimensionality: POINT and POINT Z are both 0, and each
    # counts as one coordinate. Without has_z, a Z-only edit reads as unchanged.
    for describe in (shapely.get_type_id, shapely.has_z, shapely.get_num_coordinates):
        if not np.array_equal(describe(left_geoms), describe(right_geoms)):
            return False

    # Absolute, not relative: reprojection noise doesn't shrink near the CRS's origin,
    # and in EPSG:2263 that's where western NY is.
    return bool(
        np.allclose(
            shapely.get_coordinates(left_geoms, include_z=True),
            shapely.get_coordinates(right_geoms, include_z=True),
            rtol=0.0,
            atol=coordinate_tolerance(left.crs),
            # 2D geometries pad z with NaN, and has_z already matched
            equal_nan=True,
        )
    )


def dataframes_match(left: pd.DataFrame, right: pd.DataFrame) -> bool:
    """
    Whether two dataframes hold the same data, with geometry columns compared by
    `geometries_match`.

    Non-geometry columns must be exactly equal.
    """
    if left.equals(right):
        return True
    if list(left.columns) != list(right.columns) or len(left) != len(right):
        return False

    def is_geometry(series: pd.Series) -> bool:
        return isinstance(series.dtype, gpd.array.GeometryDtype)

    geom_columns = [c for c in left.columns if is_geometry(left[c])]
    if not geom_columns:
        return False
    # Same column names don't guarantee the same types. read_df hands back a plain
    # DataFrame for parquet written without geo metadata.
    if not all(is_geometry(right[c]) for c in geom_columns):
        return False

    left = left.reset_index(drop=True)
    right = right.reset_index(drop=True)
    other_columns = [c for c in left.columns if c not in geom_columns]
    if not left[other_columns].equals(right[other_columns]):
        return False

    return all(geometries_match(left[c], right[c]) for c in geom_columns)


def compare_df_columns(left: pd.DataFrame, right: pd.DataFrame):
    lc_set = set(left.columns)
    rc_set = set(right.columns)

    type_differences = {}

    for column in lc_set & rc_set:
        left_dtype = str(left[column].dtype)
        right_dtype = str(right[column].dtype)

        if left_dtype != right_dtype:
            type_differences[column] = comparison.Simple[str](
                left=left_dtype, right=right_dtype
            )

    return comparison.Columns(
        both=lc_set & rc_set,
        left_only=lc_set - rc_set,
        right_only=rc_set - lc_set,
        type_differences=type_differences,
    )


def compare_df_keyed_rows(
    left: pd.DataFrame, right: pd.DataFrame, key_columns: list[str]
):
    assert set(key_columns).issubset(set(left.columns))
    assert set(key_columns).issubset(set(right.columns))
    left = left.set_index(key_columns)
    right = right.set_index(key_columns)

    columns = set(left.columns) & set(right.columns)
    left = left[list(columns)]
    right = right[list(columns)]

    merged: pd.DataFrame = pd.merge(
        left,
        right,
        left_on=key_columns,
        right_on=key_columns,
        how="outer",
        suffixes=("_left", "_right"),
        indicator=True,
    )
    left_only = set(merged[merged["_merge"] == "left_only"].index)
    right_only = set(merged[merged["_merge"] == "right_only"].index)

    comps: dict[str, pd.DataFrame] = {}

    both = merged[merged["_merge"] == "both"]
    for column in columns:
        comp_df = both[[column + "_left", column + "_right"]]
        left_col = comp_df[column + "_left"]
        right_col = comp_df[column + "_right"]
        # left != right treats NaN != NaN as True (IEEE-754), which would flag every
        # both-null row as a difference. Exclude those explicitly.
        differs = (left_col != right_col) & ~(left_col.isna() & right_col.isna())
        comp_df = comp_df[differs]
        comp_df.columns = pd.Index(["left", "right"])
        if len(comp_df) > 0:
            comps[column] = comp_df.copy()

    return comparison.KeyedTable(
        key_columns=key_columns,
        left_only=left_only,
        right_only=right_only,
        are_equal=(len(left_only) == 0 and len(right_only) == 0 and len(comps) == 0),
        columns_with_diffs=set(comps.keys()),
        differences_by_column=comps,
    )


def _df_to_set_of_lists(df: pd.DataFrame) -> set[list]:
    return set(list(df.itertuples(index=False, name=None)))  # type: ignore


def compare_sql_columns(
    left: str,
    right: str,
    client: postgres.PostgresClient,
    left_schema: str | None = None,
    right_schema: str | None = None,
):
    left_columns = set(client.get_table_columns(left, left_schema))
    right_columns = set(client.get_table_columns(right, right_schema))

    type_differences = {}

    left_types = client.get_column_types(left, left_schema)
    right_types = client.get_column_types(right, right_schema)

    for column in left_columns & right_columns:
        left_dtype = left_types[column]
        right_dtype = right_types[column]

        if left_dtype != right_dtype:
            type_differences[column] = comparison.Simple[str](
                left=left_dtype, right=right_dtype
            )

    return comparison.Columns(
        both=left_columns & right_columns,
        left_only=left_columns - right_columns,
        right_only=right_columns - left_columns,
        type_differences=type_differences,
    )


def compare_sql_keyed_rows(
    left: str,
    right: str,
    key_columns: list[str],
    client: postgres.PostgresClient,
    *,
    ignore_columns: list[str] | None = None,
    cast_to_numeric: list[str] | None = None,
):
    logger.info(f"Comparing {left} (left) and {right} (right) by keys {key_columns}")
    left_columns = client.get_table_columns(left)
    right_columns = client.get_table_columns(right)
    assert set(key_columns).issubset(set(left_columns))
    assert set(key_columns).issubset(set(right_columns))

    columns = set(left_columns) & set(right_columns) - set(ignore_columns or [])
    non_key_columns = columns - set(key_columns)
    keys = ", ".join([f'"{c}"' for c in key_columns])
    left_keys = ", ".join([f'"left"."{c}"' for c in key_columns])
    left_keys_alias = ", ".join([f'"left"."{c}" AS "{c}_left"' for c in key_columns])
    right_keys_alias = ", ".join([f'"right"."{c}"AS "{c}_right"' for c in key_columns])

    on = " AND ".join([f'"left"."{c}" = "right"."{c}"' for c in key_columns])
    from_clause = f'FROM {left} AS "left" FULL OUTER JOIN {right} AS "right" ON {on}'

    left_only = client.execute_select_query(
        f'SELECT {left_keys_alias} {from_clause} WHERE "right"."{key_columns[0]}" IS NULL'
    )
    right_only = client.execute_select_query(
        f'SELECT {right_keys_alias} {from_clause} WHERE "left"."{key_columns[0]}" IS NULL'
    )

    temp_table = f"_{left}__{right}__comp"
    temp_table_columns = [
        f'"left"."{c}" AS "{c}__left", "right"."{c}" AS "{c}__right"' for c in columns
    ]
    logger.info(f"Creating temporary table {temp_table}")
    client.execute_query(
        f"""
            CREATE TEMPORARY TABLE {temp_table} AS
            SELECT 
                {left_keys}, {", ".join(temp_table_columns)}
            FROM {left} AS "left" 
                INNER JOIN {right} AS "right"
                ON {on}
        """
    )

    comps: dict[str, pd.DataFrame] = {}

    def query(column: str) -> str:
        lc = f'"{column}__left"'
        rc = f'"{column}__right"'
        if cast_to_numeric and column in cast_to_numeric:
            logger.info(f"Comparing column {column} with coercion to numeric types")
            lc = lc + "::numeric"
            rc = rc + "::numeric"
        else:
            logger.info(f"Comparing column {column} with simple equality")
        return f"""
            SELECT 
                {keys}, {lc}, {rc}
            FROM {temp_table}
            WHERE {lc} IS DISTINCT FROM {rc}
        """

    def spatial_query(column: str) -> str:
        logger.info(f"Comparing column {column} spatially")
        lc = f'"{column}__left"'
        rc = f'"{column}__right"'
        return f"""
            SELECT 
                {keys},
                st_orderingequals({lc}, {rc}) AS "ordering_equal",
                st_equals({lc}, {rc}) AS "spatially_equal",
                st_geometrytype({lc}) AS "left_geom_type",
                st_geometrytype({rc}) AS "right_geom_type"
            FROM {temp_table}
            WHERE {lc} IS DISTINCT FROM {rc}
        """

    left_geom_columns = client.get_geometry_columns(left)
    right_geom_columns = client.get_geometry_columns(right)

    for column in non_key_columns:
        # simple inequality is not informative for spatial columns
        if (column in left_geom_columns) and (column in right_geom_columns):
            logger.info(f"Comparing column {column} spatially")
            comp_df = client.execute_select_query(spatial_query(column))
            comp_df = comp_df.set_index(key_columns)
            comp_df.columns = pd.Index(
                [
                    "ordering_equal",
                    "spatially_equal",
                    "left_geom_type",
                    "right_geom_type",
                ]
            )

        elif (column not in left_geom_columns) and (column not in right_geom_columns):
            comp_df = client.execute_select_query(query(column))
            comp_df = comp_df.set_index(key_columns)
            comp_df.columns = pd.Index(["left", "right"])

        # No point comparing geom and non-geom.
        # This should be caught in `column_comparison` of report
        # Other non-equivalent types are allowed - text vs varchar can produce valid comps
        else:
            continue

        if len(comp_df) > 0:
            comps[column] = comp_df.copy()

    return comparison.KeyedTable(
        key_columns=key_columns,
        left_only=_df_to_set_of_lists(left_only),
        right_only=_df_to_set_of_lists(right_only),
        are_equal=(left_only.empty and right_only.empty and len(comps) == 0),
        ignored_columns=ignore_columns,
        columns_coerced_to_numeric=cast_to_numeric,
        columns_with_diffs=set(comps.keys()),
        differences_by_column=comps,
    )


def compare_sql_rows(
    left: str,
    right: str,
    client: postgres.PostgresClient,
    *,
    ignore_columns: list[str] | None = None,
    cast_to_numeric: list[str] | None = None,
):
    left_columns = client.get_table_columns(left)
    right_columns = client.get_table_columns(right)

    columns = set(left_columns) & set(right_columns) - set(ignore_columns or [])
    if cast_to_numeric:
        _columns = [
            f'"{c}"::numeric' if c in cast_to_numeric else f'"{c}"' for c in columns
        ]
        query_columns = ",".join(_columns)
    else:
        query_columns = ",".join(f'"{c}"' for c in columns)

    def query(one, two):
        return client.execute_select_query(f"""
            SELECT {query_columns} FROM {one}
            EXCEPT
            SELECT {query_columns} FROM {two}
        """)

    left_only = query(left, right)
    right_only = query(right, left)

    return comparison.SimpleTable(
        compared_columns=columns,
        ignored_columns=ignore_columns,
        columns_coerced_to_numeric=cast_to_numeric,
        left_only=left_only,
        right_only=right_only,
        are_equal=(left_only.empty and right_only.empty),
    )


def get_df_keyed_report(
    left: pd.DataFrame, right: pd.DataFrame, key_columns: list[str]
):
    return comparison.Report(
        row_count=comparison.Simple[int](left=len(left), right=len(right)),
        column_comparison=compare_df_columns(left, right),
        data_comparison=compare_df_keyed_rows(left, right, key_columns),
    )


def get_sql_report(
    left: str,
    right: str,
    client: postgres.PostgresClient,
    *,
    key_columns: list[str] | None = None,
    ignore_columns: list[str] | None = None,
    columns_only_comparison: bool = False,
    cast_to_numeric: list[str] | None = None,
) -> comparison.SqlReport:
    left_rows = client.execute_select_query(f"SELECT count(*) AS count FROM {left}")
    right_rows = client.execute_select_query(f"SELECT count(*) AS count FROM {right}")
    if columns_only_comparison:
        data_comp: comparison.KeyedTable | comparison.SimpleTable | None = None
    elif key_columns:
        data_comp = compare_sql_keyed_rows(
            left,
            right,
            key_columns,
            client,
            ignore_columns=ignore_columns,
            cast_to_numeric=cast_to_numeric,
        )
    else:
        data_comp = compare_sql_rows(
            left,
            right,
            client,
            ignore_columns=ignore_columns,
            cast_to_numeric=cast_to_numeric,
        )
    return comparison.SqlReport(
        tables=comparison.Simple[str](left=left, right=right),
        row_count=comparison.Simple[int](
            left=left_rows["count"][0], right=right_rows["count"][0]
        ),
        column_comparison=compare_sql_columns(left, right, client),
        data_comparison=data_comp,
    )


def get_sql_report_detailed(
    schema_name_dev: str,
    table_name_dev: str,
    schema_name_prod: str,
    table_name_prod: str,
    client: postgres.PostgresClient,
) -> comparison.SqlReport:
    logger.info(
        f"Comparing {schema_name_dev}.{table_name_dev} (left) to {schema_name_prod}.{table_name_prod} (right) ..."
    )

    dev_row_count = client.execute_select_query(
        f"SELECT count(*) AS count FROM {schema_name_dev}.{table_name_dev}"
    )
    prod_row_count = client.execute_select_query(
        f"SELECT count(*) AS count FROM {schema_name_prod}.{table_name_prod}"
    )
    dev_columns = client.get_table_columns(table_name_dev, schema_name_dev)
    prod_columns = client.get_table_columns(table_name_prod, schema_name_prod)
    common_columns = set(prod_columns) & set(dev_columns)

    if (len(common_columns) != len(prod_columns)) or (
        len(common_columns) != len(dev_columns)
    ):
        logger.info(
            f"Prod and dev tables do not have the same columns. Comparing tables for common columns only: {common_columns}"
        )
        logger.info(f"{prod_columns=}")
        logger.info(f"{dev_columns=}")

    data_comp_query = f"""
        WITH combined AS (
            SELECT 
                'dev' as source,
                {", ".join(common_columns)},
                md5(CAST(dev AS text)) AS row_hash
            FROM {schema_name_dev}.{table_name_dev} as dev
            UNION ALL
            SELECT 
                'prod' as source,
                {", ".join(common_columns)},
                md5(CAST(prod AS text)) AS row_hash
            FROM {schema_name_prod}.{table_name_prod} as prod
        ),
        counts AS (
            SELECT 
                *,
                COUNT(*) OVER (PARTITION BY row_hash) AS match_count,
                COUNT(CASE WHEN source = 'dev' THEN 1 END) OVER (PARTITION BY row_hash) AS dev_count,
                COUNT(CASE WHEN source = 'prod' THEN 1 END) OVER (PARTITION BY row_hash) AS prod_count
            FROM combined
        )
        select counts.*
        FROM counts
        WHERE dev_count <> prod_count  -- Different counts = unmatched rows
        ORDER BY {", ".join(common_columns)}
    """

    data_comp_results = client.execute_select_query(data_comp_query)
    # Left represents dev and right represent prod, aligns with actual == expected convention in python tests
    left_only = (
        data_comp_results[data_comp_results["source"] == "dev"]
        .drop(columns="source")
        .reset_index(drop=True)
    )
    right_only = (
        data_comp_results[data_comp_results["source"] == "prod"]
        .drop(columns="source")
        .reset_index(drop=True)
    )
    are_equal = left_only.empty and right_only.empty

    data_comp = comparison.SimpleTable(
        compared_columns=common_columns,
        ignored_columns=None,
        columns_coerced_to_numeric=None,
        left_only=left_only,
        right_only=right_only,
        are_equal=are_equal,
    )

    return comparison.SqlReport(
        tables=comparison.Simple[str](left=table_name_dev, right=table_name_prod),
        row_count=comparison.Simple[int](
            left=dev_row_count["count"][0], right=prod_row_count["count"][0]
        ),
        column_comparison=compare_sql_columns(
            left=table_name_dev, right=table_name_prod, client=client
        ),
        data_comparison=data_comp,
    )
